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

mod tests {
    use goose_ir::BinaryOp;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::ScalarFunc;
    use goose_ir::ScalarValue;
    use goose_ir::UnaryOp;
    use goose_ir::VariantValue;
    use goose_ir::binary;
    use goose_ir::cast;
    use goose_ir::col;
    use goose_ir::col_with_id;
    use goose_ir::count_star;
    use goose_ir::is_null;
    use goose_ir::lit;
    use goose_ir::scalar_fn;
    use goose_vector::AlignedBuffer;
    use goose_vector::Bitmap;
    use goose_vector::DictionaryVector;

    use super::dag::Op;
    use super::filter::Plan;
    use super::matchers::CompiledInSet;
    use super::*;

    fn batch() -> RowVector {
        let schema = Schema::new(vec![Field::new("n", DataType::Int64, true)]);
        let values = [
            ScalarValue::Int64(4),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(2),
        ];
        let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
        RowVector::new(Arc::new(schema), vec![Arc::new(column)]).unwrap()
    }

    fn values(vector: &Vector) -> Vec<ScalarValue> {
        (0..vector.len()).map(|i| vector.get_scalar(i)).collect()
    }

    #[test]
    fn projections_and_filters_match_the_evaluator_with_and_without_hints() {
        let batch = batch();
        let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, true, true]));
        let selected = batch.clone().with_selection(active.clone());
        let exprs = [
            binary(col("n"), BinaryOp::Add, lit(1_i64)),
            binary(col("n"), BinaryOp::Gt, lit(0_i64)),
        ];
        let hints = CompileHints::new().with_infallible_outputs(vec![true, true]);
        let single = CompileHints::new().with_infallible_outputs(vec![true]);
        for hints in [None, Some(&hints)] {
            let program = ExprCompiler::compile(&exprs, &batch.schema, hints).unwrap();
            assert_eq!(program.bound_slots.len(), 1);
            assert_eq!(
                program.output_types(),
                &[DataType::Int64, DataType::Boolean]
            );
            let hints = hints.map(|_| &single);
            for input in [&batch, &selected] {
                let outputs = program.eval(input).unwrap();
                let mask = input.selection.as_ref();
                let explicit = program.eval_with_active(&batch, mask).unwrap();
                for (i, expr) in exprs.iter().enumerate() {
                    let expected = expr_eval::eval_expr(expr, input).unwrap();
                    let one = ExprCompiler::compile_one(expr, &batch.schema, hints).unwrap();
                    let result = one.eval_one(&batch, mask).unwrap();
                    for actual in [&outputs[i], &explicit[i], &result] {
                        assert_eq!(actual.data_type(), program.output_types()[i]);
                        assert_eq!(values(actual), values(&expected));
                    }
                }
                let filter = ExprCompiler::compile_filter(&exprs[1], &batch.schema, hints).unwrap();
                let actual = filter.eval_one(&batch, mask).unwrap();
                assert_eq!(actual.data_type(), filter.output_types()[0]);
                let expected = expr_eval::eval_filter(&exprs[1], input).unwrap();
                assert_eq!(filter.eval_filter(input).unwrap(), expected);
                assert_eq!(
                    filter.eval_filter_with_active(&batch, mask).unwrap(),
                    expected
                );
            }
        }
    }

    #[test]
    fn explicit_widening_and_try_preserve_single_pass_resolved_types() {
        let batch = batch();
        let widened = Expr::BinaryExpr {
            left: Box::new(lit(i32::MAX)),
            op: BinaryOp::Add,
            right: Box::new(lit(1_i32)),
            data_type: DataType::Int64,
        };
        let program = ExprCompiler::compile_one(&widened, &batch.schema, None).unwrap();
        assert_eq!(program.output_types(), &[DataType::Int64]);
        let actual = program.eval_one(&batch, None).unwrap();
        assert_eq!(actual.data_type(), DataType::Int64);
        assert_eq!(actual.get_scalar(0), ScalarValue::Int64(1 << 31));

        let try_widened = Expr::Try(Box::new(widened));
        let try_prog = ExprCompiler::compile_one(&try_widened, &batch.schema, None).unwrap();
        assert_eq!(try_prog.output_types(), &[DataType::Int64]);
        let empty_mask = SelectivityVector::empty(batch.num_rows);
        let actual = try_prog.eval_one(&batch, Some(&empty_mask)).unwrap();
        assert_eq!(actual.data_type(), DataType::Int64);

        // Wrapping Int64 * UInt64 in TRY (or compiling an already-bound tree from
        // `type_check_expr`) must preserve Decimal(20, 0) across compile, normal evaluation,
        // empty selection, and TRY error recovery.
        let mixed_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Int64, true),
            Field::new("u", DataType::UInt64, true),
        ]));
        let prod = binary(col("s"), BinaryOp::Mul, col("u"));
        let already_bound = goose_function::type_check_expr(prod.clone(), &mixed_schema).unwrap();
        assert_eq!(already_bound.get_type(), DataType::Decimal(20, 0));

        let plain = ExprCompiler::compile_one(&prod, &mixed_schema, None).unwrap();
        let recompiled = ExprCompiler::compile_one(&already_bound, &mixed_schema, None).unwrap();
        let wrapped =
            ExprCompiler::compile_one(&Expr::Try(Box::new(prod.clone())), &mixed_schema, None)
                .unwrap();
        let wrapped_bound =
            ExprCompiler::compile_one(&Expr::Try(Box::new(already_bound)), &mixed_schema, None)
                .unwrap();
        let abs_wrapped = ExprCompiler::compile_one(
            &Expr::ScalarFunction {
                func: ScalarFunc::Abs,
                args: vec![prod],
                data_type: DataType::Null,
            },
            &mixed_schema,
            None,
        )
        .unwrap();
        assert_eq!(plain.output_types(), &[DataType::Decimal(20, 0)]);
        assert_eq!(recompiled.output_types(), &[DataType::Decimal(20, 0)]);
        assert_eq!(wrapped.output_types(), &[DataType::Decimal(20, 0)]);
        assert_eq!(wrapped_bound.output_types(), &[DataType::Decimal(20, 0)]);
        assert_eq!(abs_wrapped.output_types(), &[DataType::Decimal(20, 0)]);
        assert!(wrapped.is_infallible());
        assert!(wrapped_bound.is_infallible());

        let mixed_batch = RowVector::new(
            Arc::clone(&mixed_schema),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[ScalarValue::Int64(3), ScalarValue::Int64(i64::MAX)],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::UInt64,
                        &[ScalarValue::UInt64(7), ScalarValue::UInt64(u64::MAX)],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let only_first = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false]));
        let mixed_empty = SelectivityVector::empty(mixed_batch.num_rows);
        for prog in [&wrapped, &wrapped_bound] {
            let empty_out = prog.eval_one(&mixed_batch, Some(&mixed_empty)).unwrap();
            assert_eq!(empty_out.data_type(), DataType::Decimal(20, 0));

            let ok_out = prog.eval_one(&mixed_batch, Some(&only_first)).unwrap();
            assert_eq!(ok_out.data_type(), DataType::Decimal(20, 0));
            assert_eq!(ok_out.get_scalar(0), ScalarValue::Decimal128(21, 20, 0));

            // Row 1 overflows Decimal(20, 0), forcing TRY's error-recovery path.
            let recovered = prog.eval_one(&mixed_batch, None).unwrap();
            assert_eq!(recovered.data_type(), DataType::Decimal(20, 0));
            assert_eq!(
                values(&recovered),
                vec![
                    ScalarValue::Decimal128(21, 20, 0),
                    ScalarValue::Null(DataType::Decimal(20, 0)),
                ]
            );
        }
        let recompiled_ok = recompiled
            .eval_one(&mixed_batch, Some(&only_first))
            .unwrap();
        assert_eq!(recompiled_ok.data_type(), DataType::Decimal(20, 0));
        assert_eq!(
            recompiled_ok.get_scalar(0),
            ScalarValue::Decimal128(21, 20, 0)
        );

        // Unary-negative literal preserved in ROUND(Decimal(8, 2), -1) -> Decimal(8, 0),
        // and Date32 +/- NULL resolves cleanly to Date32.
        let special_schema = Arc::new(Schema::new(vec![
            Field::new("dec", DataType::Decimal(8, 2), true),
            Field::new("dt", DataType::Date32, true),
        ]));
        let special_batch = RowVector::new(
            Arc::clone(&special_schema),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Decimal(8, 2),
                        &[ScalarValue::Decimal128(12_345, 8, 2)],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(&DataType::Date32, &[ScalarValue::Date32(10)]).unwrap(),
                ),
            ],
        )
        .unwrap();
        let round_neg = Expr::ScalarFunction {
            func: ScalarFunc::Round,
            args: vec![
                col("dec"),
                Expr::UnaryExpr {
                    op: UnaryOp::Neg,
                    expr: Box::new(lit(1_i64)),
                    data_type: DataType::Null,
                },
            ],
            data_type: DataType::Null,
        };
        let round_prog = ExprCompiler::compile_one(&round_neg, &special_schema, None).unwrap();
        assert_eq!(round_prog.output_types(), &[DataType::Decimal(8, 0)]);
        let round_out = round_prog.eval_one(&special_batch, None).unwrap();
        assert_eq!(round_out.data_type(), DataType::Decimal(8, 0));
        assert_eq!(round_out.get_scalar(0), ScalarValue::Decimal128(120, 8, 0));

        for op in [BinaryOp::Add, BinaryOp::Sub] {
            let date_null = binary(col("dt"), op, lit(ScalarValue::Null(DataType::Null)));
            let prog = ExprCompiler::compile_one(&date_null, &special_schema, None).unwrap();
            assert_eq!(prog.output_types(), &[DataType::Date32]);
            let out = prog.eval_one(&special_batch, None).unwrap();
            assert_eq!(out.data_type(), DataType::Date32);
            assert_eq!(out.get_scalar(0), ScalarValue::Null(DataType::Date32));
        }

        // Explicit identity CAST preserves non-literal status inside parent CASE/binary nodes
        // so contextual literal narrowing cannot downgrade Int64 to Int32.
        let case_schema = Arc::new(Schema::new(vec![
            Field::new("flag", DataType::Boolean, true),
            Field::new("i32_col", DataType::Int32, true),
        ]));
        let case_expr = Expr::Case {
            operand: None,
            when_then: vec![(col("flag"), col("i32_col"))],
            else_expr: Some(Box::new(Expr::Cast {
                expr: Box::new(lit(1_i64)),
                data_type: DataType::Int64,
            })),
            data_type: DataType::Null,
        };
        let added = binary(case_expr, BinaryOp::Add, lit(1_i32));
        let case_prog = ExprCompiler::compile_one(&added, &case_schema, None).unwrap();
        assert_eq!(case_prog.output_types(), &[DataType::Int64]);
        let case_batch = RowVector::new(
            Arc::clone(&case_schema),
            vec![
                Arc::new(
                    Vector::from_scalars(&DataType::Boolean, &[ScalarValue::Boolean(true)])
                        .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(i32::MAX)])
                        .unwrap(),
                ),
            ],
        )
        .unwrap();
        let case_out = case_prog.eval_one(&case_batch, None).unwrap();
        assert_eq!(case_out.data_type(), DataType::Int64);
        assert_eq!(
            case_out.get_scalar(0),
            ScalarValue::Int64(i64::from(i32::MAX) + 1)
        );

        // Public IR builders (`scalar_fn`, `binary`) attach provisional types before column
        // binding; ExprCompiler must accept them while still rejecting explicit mismatches.
        let coal_builder = goose_ir::scalar_fn(ScalarFunc::Coalesce, vec![col("n"), lit(0_i32)]);
        let coal_prog = ExprCompiler::compile_one(&coal_builder, &batch.schema, None).unwrap();
        assert_eq!(coal_prog.output_types(), &[DataType::Int64]);
        let date_sub = binary(
            lit(ScalarValue::Date32(10)),
            BinaryOp::Sub,
            lit(ScalarValue::Date32(3)),
        );
        let date_sub_prog = ExprCompiler::compile_one(&date_sub, &batch.schema, None).unwrap();
        assert_eq!(date_sub_prog.output_types(), &[DataType::Int64]);
        let date_sub_out = date_sub_prog.eval_one(&batch, None).unwrap();
        assert_eq!(date_sub_out.get_scalar(0), ScalarValue::Int64(7));

        // Unary negation wrapping a public builder with provisional metadata compiles cleanly.
        let neg_coal = goose_ir::unary(UnaryOp::Neg, coal_builder);
        let neg_coal_prog = ExprCompiler::compile_one(&neg_coal, &batch.schema, None).unwrap();
        assert_eq!(neg_coal_prog.output_types(), &[DataType::Int64]);
        assert_eq!(
            neg_coal_prog.eval_one(&batch, None).unwrap().get_scalar(0),
            ScalarValue::Int64(-4)
        );

        // ROUND with an identity-cast literal preserves scale inference (`Decimal(3, 0)`).
        let round_cast_schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            DataType::Decimal(3, 2),
            true,
        )]));
        let round_cast_batch = RowVector::new(
            Arc::clone(&round_cast_schema),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Decimal(3, 2),
                    &[ScalarValue::Decimal128(999, 3, 2)],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let round_cast = goose_ir::scalar_fn(
            ScalarFunc::Round,
            vec![
                col("d"),
                Expr::Cast {
                    expr: Box::new(lit(0_i64)),
                    data_type: DataType::Int64,
                },
            ],
        );
        let round_cast_prog =
            ExprCompiler::compile_one(&round_cast, &round_cast_schema, None).unwrap();
        assert_eq!(round_cast_prog.output_types(), &[DataType::Decimal(3, 0)]);
        let round_cast_out = round_cast_prog.eval_one(&round_cast_batch, None).unwrap();
        assert_eq!(round_cast_out.data_type(), DataType::Decimal(3, 0));
        assert_eq!(
            round_cast_out.get_scalar(0),
            ScalarValue::Decimal128(10, 3, 0)
        );

        // Explicit widening applies when the declared output type overrides the provisional
        // builder type (here a bound Int32 COALESCE operand widened explicitly to Int64), while
        // raw public-builder expressions with provisional metadata (`COALESCE(x: Float32, 0_f64)
        // + 1_f32`) agree identically with pre-bound `type_check_expr`.
        let i32_schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
        let i32_batch = RowVector::new(
            Arc::clone(&i32_schema),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(i32::MAX)]).unwrap(),
            )],
        )
        .unwrap();
        let bound_coal_i32 = goose_function::type_check_expr(
            goose_ir::scalar_fn(ScalarFunc::Coalesce, vec![col("n"), lit(0_i64)]),
            &i32_schema,
        )
        .unwrap();
        assert_eq!(bound_coal_i32.get_type(), DataType::Int32);
        let wide_coal_add = Expr::BinaryExpr {
            left: Box::new(bound_coal_i32),
            op: BinaryOp::Add,
            right: Box::new(lit(1_i32)),
            data_type: DataType::Int64,
        };
        let wide_coal_prog = ExprCompiler::compile_one(&wide_coal_add, &i32_schema, None).unwrap();
        assert_eq!(wide_coal_prog.output_types(), &[DataType::Int64]);
        let wide_coal_out = wide_coal_prog.eval_one(&i32_batch, None).unwrap();
        assert_eq!(wide_coal_out.data_type(), DataType::Int64);
        assert_eq!(
            wide_coal_out.get_scalar(0),
            ScalarValue::Int64(i64::from(i32::MAX) + 1)
        );

        let f32_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float32, true)]));
        let f32_batch = RowVector::new(
            Arc::clone(&f32_schema),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Float32, &[ScalarValue::Float32(16_777_216.0)])
                    .unwrap(),
            )],
        )
        .unwrap();
        let raw_f32_add = binary(
            goose_ir::scalar_fn(ScalarFunc::Coalesce, vec![col("x"), lit(0.0_f64)]),
            BinaryOp::Add,
            lit(1.0_f32),
        );
        let bound_f32_add =
            goose_function::type_check_expr(raw_f32_add.clone(), &f32_schema).unwrap();
        let raw_f32_prog = ExprCompiler::compile_one(&raw_f32_add, &f32_schema, None).unwrap();
        let bound_f32_prog = ExprCompiler::compile_one(&bound_f32_add, &f32_schema, None).unwrap();
        assert_eq!(raw_f32_prog.output_types(), &[DataType::Float32]);
        assert_eq!(bound_f32_prog.output_types(), &[DataType::Float32]);
        assert_eq!(
            raw_f32_prog
                .eval_one(&f32_batch, None)
                .unwrap()
                .get_scalar(0),
            ScalarValue::Float32(16_777_216.0)
        );
        assert_eq!(
            bound_f32_prog
                .eval_one(&f32_batch, None)
                .unwrap()
                .get_scalar(0),
            ScalarValue::Float32(16_777_216.0)
        );

        // Provisional decimal precision from public builders must NOT override the wider bound
        // decimal precision (`COALESCE(d: Decimal(5,0), 0::Decimal(1,0)) + 1::Decimal(1,0)`).
        let dec5_schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            DataType::Decimal(5, 0),
            true,
        )]));
        let dec5_batch = RowVector::new(
            Arc::clone(&dec5_schema),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Decimal(5, 0),
                    &[ScalarValue::Decimal128(100, 5, 0)],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let prov_dec_add = binary(
            goose_ir::scalar_fn(
                ScalarFunc::Coalesce,
                vec![col("d"), lit(ScalarValue::Decimal128(0, 1, 0))],
            ),
            BinaryOp::Add,
            lit(ScalarValue::Decimal128(1, 1, 0)),
        );
        let prov_dec_prog = ExprCompiler::compile_one(&prov_dec_add, &dec5_schema, None).unwrap();
        assert_eq!(prov_dec_prog.output_types(), &[DataType::Decimal(6, 0)]);
        let prov_dec_out = prov_dec_prog.eval_one(&dec5_batch, None).unwrap();
        assert_eq!(prov_dec_out.data_type(), DataType::Decimal(6, 0));
        assert_eq!(
            prov_dec_out.get_scalar(0),
            ScalarValue::Decimal128(101, 6, 0)
        );

        // Comparisons and BETWEEN preserve checked identity-cast temporal string literals.
        let ts_schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::TimestampMicros,
            true,
        )]));
        let ts_batch = RowVector::new(
            Arc::clone(&ts_schema),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::TimestampMicros,
                    &[ScalarValue::TimestampMicros(0)],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let ts_lit = Expr::Cast {
            expr: Box::new(lit("1970-01-01 00:00:00")),
            data_type: DataType::Utf8,
        };
        let ts_eq = binary(col("ts"), BinaryOp::Eq, ts_lit.clone());
        let ts_eq_prog = ExprCompiler::compile_filter(&ts_eq, &ts_schema, None).unwrap();
        assert_eq!(ts_eq_prog.eval_filter(&ts_batch).unwrap().active_count(), 1);
        let ts_between = Expr::Between {
            expr: Box::new(col("ts")),
            negated: false,
            low: Box::new(ts_lit.clone()),
            high: Box::new(ts_lit),
        };
        let ts_between_prog = ExprCompiler::compile_filter(&ts_between, &ts_schema, None).unwrap();
        assert_eq!(
            ts_between_prog
                .eval_filter(&ts_batch)
                .unwrap()
                .active_count(),
            1
        );
    }

    #[test]
    fn rejects_unsound_types_invalid_literals_boolean_arithmetic_and_narrowing_div() {
        let schema = Schema::new(vec![
            Field::new("x", DataType::Float64, true),
            Field::new("n", DataType::Int64, true),
        ]);
        for bad in [
            Expr::UnaryExpr {
                op: UnaryOp::Neg,
                expr: Box::new(lit(1_i32)),
                data_type: DataType::Int64,
            },
            Expr::ScalarFunction {
                func: ScalarFunc::Abs,
                args: vec![lit(1_i32)],
                data_type: DataType::Int64,
            },
            Expr::BinaryExpr {
                left: Box::new(lit(1_i32)),
                op: BinaryOp::IntDiv,
                right: Box::new(lit(1_i32)),
                data_type: DataType::Int64,
            },
            Expr::BinaryExpr {
                left: Box::new(lit(1_i16)),
                op: BinaryOp::Div,
                right: Box::new(lit(0_i16)),
                data_type: DataType::Float32,
            },
            Expr::BinaryExpr {
                left: Box::new(lit(true)),
                op: BinaryOp::Add,
                right: Box::new(lit(true)),
                data_type: DataType::Null,
            },
            Expr::UnaryExpr {
                op: UnaryOp::Not,
                expr: Box::new(lit(1_i64)),
                data_type: DataType::Boolean,
            },
        ] {
            assert_eq!(
                ExprCompiler::compile_one(&bad, &schema, None)
                    .unwrap_err()
                    .code,
                ErrorCode::TypeMismatch
            );
        }

        // Out-of-precision decimal literals must be rejected before infallibility proofs.
        let bad_dec = binary(
            lit(ScalarValue::Decimal128(99, 1, 0)),
            BinaryOp::Add,
            lit(ScalarValue::Decimal128(1, 1, 0)),
        );
        assert_eq!(
            ExprCompiler::compile_one(&bad_dec, &schema, None)
                .unwrap_err()
                .code,
            ErrorCode::Overflow
        );

        // Invalid decimal precision/scale in schema must return an error instead of panicking.
        let bad_dec_schema = Schema::new(vec![Field::new("d", DataType::Decimal(10, -1), true)]);
        let round_bad = goose_ir::scalar_fn(ScalarFunc::Round, vec![col("d"), lit(1_i64)]);
        assert!(ExprCompiler::compile_one(&round_bad, &bad_dec_schema, None).is_err());

        let floor_x = Expr::ScalarFunction {
            func: ScalarFunc::Floor,
            args: vec![col("x")],
            data_type: DataType::Null,
        };
        let prog = ExprCompiler::compile_one(&floor_x, &schema, None).unwrap();
        assert_eq!(prog.output_types(), &[DataType::Float64]);
        assert_eq!(
            ExprCompiler::compile_filter(&floor_x, &schema, None)
                .unwrap_err()
                .code,
            ErrorCode::TypeMismatch
        );

        let coalesce = Expr::ScalarFunction {
            func: ScalarFunc::Coalesce,
            args: vec![col("n"), lit(0_i32)],
            data_type: DataType::Null,
        };
        let prog = ExprCompiler::compile_one(&coalesce, &schema, None).unwrap();
        assert_eq!(prog.output_types(), &[DataType::Int64]);
    }

    #[test]
    fn validation_reaches_nested_inputs_even_with_proofs() {
        let schema = &batch().schema;
        let hints = CompileHints::new().with_infallible_outputs(vec![true]);
        let abs = |args| Expr::ScalarFunction {
            func: ScalarFunc::Abs,
            args,
            data_type: DataType::Int64,
        };
        let unnest = Expr::ScalarFunction {
            func: ScalarFunc::Unnest,
            args: vec![col("n")],
            data_type: DataType::Null,
        };
        for expr in [
            col("missing"),
            count_star(),
            unnest,
            Expr::OuterColumn {
                id: ColumnId::UNBOUND,
                qualifier: None,
                name: "n".into(),
                data_type: DataType::Int64,
                nullable: true,
                depth: 1,
            },
            Expr::Grouping(vec![col("n")]),
            abs(vec![]),
            abs(vec![col("n"), col("n")]),
            abs(vec![count_star()]),
        ] {
            let err = ExprCompiler::compile_one(&expr, schema, Some(&hints)).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidSql);
            assert!(ExprCompiler::compile_filter(&is_null(expr), schema, None).is_err());
        }
    }

    #[test]
    fn every_evaluation_checks_width_types_physical_vectors_and_bindings() {
        let schema = &batch().schema;
        let program = ExprCompiler::compile_filter(&is_null(col("n")), schema, None).unwrap();
        for fields in [
            vec![],
            vec![Field::new("n", DataType::Utf8, true)],
            vec![Field::new("n", DataType::Null, true)],
            vec![Field::new("renamed", DataType::Int64, true)],
        ] {
            let input = RowVector::empty(Arc::new(Schema::new(fields)));
            assert_eq!(
                program.eval(&input).unwrap_err().code,
                ErrorCode::TypeMismatch
            );
            assert!(program.eval_one(&input, None).is_err());
            assert!(program.eval_filter(&input).is_err());
        }
        // Physical column vector type mismatch even when schema metadata matches.
        let bad_col =
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("x".into())]).unwrap();
        let bad_batch = RowVector::new(Arc::clone(schema), vec![Arc::new(bad_col)]).unwrap();
        assert_eq!(
            program.eval(&bad_batch).unwrap_err().code,
            ErrorCode::TypeMismatch
        );

        // Narrow decimal physical Flat(Int64) storage remains accepted for Decimal(p <= 18, s),
        // while Dictionary(Constant(Int64)) is rejected because eval_expr only widens Flat(Int64).
        let dec_schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            DataType::Decimal(10, 2),
            true,
        )]));
        let narrow_col =
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(125)]).unwrap();
        let narrow_batch =
            RowVector::new(Arc::clone(&dec_schema), vec![Arc::new(narrow_col)]).unwrap();
        let dec_prog = ExprCompiler::compile_one(&col("d"), &dec_schema, None).unwrap();
        let out = dec_prog.eval_one(&narrow_batch, None).unwrap();
        assert_eq!(out.data_type(), DataType::Decimal(10, 2));

        let bad_dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0_u32]),
            values: Arc::new(Vector::new_constant(ScalarValue::Int64(125), 1)),
            nulls: None,
        });
        let bad_dict_batch =
            RowVector::new(Arc::clone(&dec_schema), vec![Arc::new(bad_dict)]).unwrap();
        assert_eq!(
            dec_prog.eval_one(&bad_dict_batch, None).unwrap_err().code,
            ErrorCode::TypeMismatch
        );

        // Out-of-precision narrow decimal storage must be rejected before evaluation so it cannot
        // violate infallible decimal addition proofs.
        let tight_dec_schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            DataType::Decimal(1, 0),
            true,
        )]));
        let tight_sum = binary(col("d"), BinaryOp::Add, col("d"));
        let tight_prog = ExprCompiler::compile_one(&tight_sum, &tight_dec_schema, None).unwrap();
        assert!(tight_prog.is_infallible());
        let overflow_const = RowVector::new(
            Arc::clone(&tight_dec_schema),
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(99), 1))],
        )
        .unwrap();
        assert_eq!(
            tight_prog.eval_one(&overflow_const, None).unwrap_err().code,
            ErrorCode::Overflow
        );
        let overflow_flat = RowVector::new(
            Arc::clone(&tight_dec_schema),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(99)]).unwrap(),
            )],
        )
        .unwrap();
        assert_eq!(
            tight_prog.eval_one(&overflow_flat, None).unwrap_err().code,
            ErrorCode::Overflow
        );
        // Out-of-precision native Decimal128 storage must also be rejected before evaluation.
        let overflow_native_const = RowVector::new(
            Arc::clone(&tight_dec_schema),
            vec![Arc::new(Vector::new_constant(
                ScalarValue::Decimal128(99, 1, 0),
                1,
            ))],
        )
        .unwrap();
        assert_eq!(
            tight_prog
                .eval_one(&overflow_native_const, None)
                .unwrap_err()
                .code,
            ErrorCode::Overflow
        );
        let overflow_native_flat = RowVector::new(
            Arc::clone(&tight_dec_schema),
            vec![Arc::new(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[99_i128]),
                precision: 1,
                scale: 0,
                nulls: None,
            }))],
        )
        .unwrap();
        assert_eq!(
            tight_prog
                .eval_one(&overflow_native_flat, None)
                .unwrap_err()
                .code,
            ErrorCode::Overflow
        );

        let column = col_with_id(ColumnId(1), None, "n", DataType::Int64);
        let program = ExprCompiler::compile_one(&column, schema, None).unwrap();
        let rebound = schema.field(0).clone().with_id(ColumnId(2));
        let input = RowVector::empty(Arc::new(Schema::new(vec![rebound])));
        assert!(program.eval(&input).is_err());
    }

    #[test]
    fn active_mask_length_and_batch_selection_intersection_are_enforced() {
        let batch = batch();
        let sel = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, false]));
        let selected = batch.clone().with_selection(sel);
        let pred = binary(col("n"), BinaryOp::Gt, lit(0_i64));
        let filter = ExprCompiler::compile_filter(&pred, &batch.schema, None).unwrap();

        // Explicit mask selecting row 2 must NOT reactivate row 2 filtered out by batch.selection.
        let other = SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, false, true]));
        let res = filter
            .eval_filter_with_active(&selected, Some(&other))
            .unwrap();
        assert_eq!(res.active_count(), 0);

        // Wrong mask length returns a clean error instead of panicking.
        let wrong_len = SelectivityVector::all(batch.num_rows + 2);
        assert_eq!(
            filter
                .eval_filter_with_active(&batch, Some(&wrong_len))
                .unwrap_err()
                .code,
            ErrorCode::InvalidSql
        );
        assert_eq!(
            filter.eval_one(&batch, Some(&wrong_len)).unwrap_err().code,
            ErrorCode::InvalidSql
        );
    }

    #[test]
    fn filter_type_and_hint_dimensions_are_checked() {
        let schema = &batch().schema;
        assert!(ExprCompiler::compile_filter(&lit(1_i64), schema, None).is_err());
        // Even a program compiled via compile_one cannot bypass the filter contract.
        let non_bool =
            ExprCompiler::compile_one(&lit(ScalarValue::Null(DataType::Int64)), schema, None)
                .unwrap();
        assert_eq!(
            non_bool.eval_filter(&batch()).unwrap_err().code,
            ErrorCode::TypeMismatch
        );
        let null = lit(ScalarValue::Null(DataType::Null));
        assert!(ExprCompiler::compile_filter(&null, schema, None).is_ok());
        for hints in [
            CompileHints::new().with_non_null_slots(2, [1]),
            CompileHints::new().with_infallible_outputs(vec![false, false]),
        ] {
            assert!(ExprCompiler::compile_one(&col("n"), schema, Some(&hints)).is_err());
        }
    }

    #[test]
    fn hints_extend_static_proofs_by_output_index() {
        let schema = &batch().schema;
        let exprs = [col("n"), binary(col("n"), BinaryOp::Add, lit(1_i64))];
        let program = ExprCompiler::compile(&exprs, schema, None).unwrap();
        assert!(!program.is_infallible());
        assert!(program.is_output_infallible(0));
        assert!(!program.is_output_infallible(1));
        assert!(CompileHints::new().is_empty());
        let hints = CompileHints::new()
            .with_non_null_slots(1, [0, 3])
            .with_infallible_outputs(vec![false, true]);
        assert!(!hints.is_empty());
        assert_eq!(hints.non_null_slots(), &[true]);
        assert!(hints.is_slot_non_null(0));
        assert!(!hints.is_slot_non_null(3));
        let program = ExprCompiler::compile(&exprs, schema, Some(&hints)).unwrap();
        assert!(program.is_infallible());
        assert!(!program.is_output_infallible(2));
    }

    #[test]
    fn single_output_methods_reject_empty_and_multi_output_programs() {
        let batch = batch();
        for exprs in [vec![], vec![col("n"), col("n")]] {
            let program = ExprCompiler::compile(&exprs, &batch.schema, None).unwrap();
            assert_eq!(program.is_empty(), exprs.is_empty());
            assert!(program.eval_one(&batch, None).is_err());
            assert!(program.eval_filter(&batch).is_err());
        }
    }

    fn input(columns: Vec<(&str, Vector)>) -> RowVector {
        let fields = columns
            .iter()
            .map(|(name, v)| Field::new(*name, v.data_type(), true))
            .collect();
        let columns = columns.into_iter().map(|(_, v)| Arc::new(v)).collect();
        RowVector::new(Arc::new(Schema::new(fields)), columns).unwrap()
    }

    fn encodings(values: &[ScalarValue]) -> [Vector; 3] {
        let flat = Vector::from_scalars(&values[0].data_type(), values).unwrap();
        let len = 2 * values.len();
        let codes = AlignedBuffer::from_fn(len, |r| (r % values.len()) as u32);
        [
            flat.take(codes.as_slice()),
            Vector::Dictionary(DictionaryVector {
                values: Arc::new(flat),
                indices: codes,
                nulls: Some(Bitmap::from_bools(
                    &(0..len).map(|i| i != len - 1).collect::<Vec<_>>(),
                )),
            }),
            Vector::new_constant(values[0].clone(), len),
        ]
    }

    fn assert_values(a: &Vector, b: &Vector, mask: Option<&SelectivityVector>) {
        assert_eq!(a.data_type(), b.data_type());
        assert_eq!(a.len(), b.len());
        for i in mask
            .unwrap_or(&SelectivityVector::all(a.len()))
            .iter_selected()
        {
            match (a.get_scalar(i), b.get_scalar(i)) {
                (ScalarValue::Float64(x), ScalarValue::Float64(y)) => {
                    assert_eq!(x.to_bits(), y.to_bits(), "row {i}")
                }
                (ScalarValue::Float32(x), ScalarValue::Float32(y)) => {
                    assert_eq!(x.to_bits(), y.to_bits(), "row {i}")
                }
                (x, y) => assert_eq!(x, y, "row {i}"),
            }
        }
    }

    // Compare the same checked trees in both execution paths. Inactive lanes
    // have no observable value. Filters must agree on the entire bitmap.
    fn differential(exprs: &[Expr], batch: &RowVector) -> CompiledProgram {
        let program = ExprCompiler::compile(exprs, &batch.schema, None).unwrap();
        let checked: Vec<_> = exprs
            .iter()
            .map(|e| prepare_scalar_expr(e, &batch.schema).unwrap())
            .collect();
        let singles: Vec<_> = exprs
            .iter()
            .map(|e| ExprCompiler::compile_one(e, &batch.schema, None).unwrap())
            .collect();
        let n = batch.num_rows;
        let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(
            &(0..n).map(|i| i % 3 != 1).collect::<Vec<_>>(),
        ));
        let empty = SelectivityVector::empty(n);
        for active in [None, Some(&mask), Some(&empty)] {
            let out = program.eval_with_active(batch, active).unwrap();
            let selected = active.map_or_else(
                || batch.clone(),
                |m| batch.clone().with_selection(m.clone()),
            );
            let implicit = program.eval(&selected).unwrap();
            for (i, e) in checked.iter().enumerate() {
                let expected = expr_eval::eval_expr_with_active(e, batch, active).unwrap();
                assert_values(&out[i], &expected, active);
                assert_values(&implicit[i], &expected, active);
                let one = &singles[i];
                assert_values(&one.eval_one(batch, active).unwrap(), &expected, active);
                if matches!(e.get_type(), DataType::Boolean | DataType::Null) {
                    let expected = expr_eval::eval_filter_with_active(e, batch, active).unwrap();
                    assert_eq!(
                        one.eval_filter_with_active(batch, active).unwrap(),
                        expected,
                        "{e}"
                    );
                    assert_eq!(one.eval_filter(&selected).unwrap(), expected, "{e}");
                }
            }
        }
        program
    }

    fn root(program: &CompiledProgram, i: usize) -> &Op {
        program.block.nodes[program.block.outputs[i]].op.as_ref()
    }

    fn membership(expr: Expr, list: Vec<Expr>, negated: bool) -> Expr {
        Expr::InList {
            expr: Box::new(expr),
            list,
            negated,
        }
    }

    fn searched(branches: Vec<(Expr, Expr)>, otherwise: Expr) -> Expr {
        Expr::Case {
            operand: None,
            when_then: branches,
            else_expr: Some(Box::new(otherwise)),
            data_type: DataType::Null,
        }
    }

    fn quotient() -> Expr {
        binary(lit(100_i64), BinaryOp::IntDiv, col("i"))
    }

    fn compare(op: BinaryOp, n: i64) -> Expr {
        binary(col("i"), op, lit(n))
    }

    #[test]
    fn shared_nodes_release_after_last_consumer() {
        let add = binary(col("i"), BinaryOp::Add, lit(1_i64));
        let exprs = [
            add.clone(),
            binary(add.clone(), BinaryOp::Mul, add.clone()),
            binary(add, BinaryOp::Add, lit(2_i64)),
        ];
        for v in encodings(&[
            4_i64.into(),
            (-3_i64).into(),
            ScalarValue::Null(DataType::Int64),
        ]) {
            let program = differential(&exprs, &input(vec![("i", v)]));
            assert_eq!(program.node_count(), 6);
            let shared = program.block.outputs[0];
            assert_eq!(program.block.nodes[shared].uses, 4);
            assert_eq!(
                program.block.nodes[program.block.outputs[1]].inputs,
                [shared, shared]
            );
        }
    }

    #[test]
    fn physical_identity_keeps_bits_slots_and_cast_targets() {
        let batch = input(vec![
            ("i", Vector::new_constant(4_i64.into(), 3)),
            ("j", Vector::new_constant(9_i64.into(), 3)),
        ]);
        let exprs = [
            lit(-0.0_f64),
            lit(0.0_f64),
            lit(-0.0_f32),
            lit(0.0_f32),
            lit(f64::from_bits(0x7ff8000000000001)),
            lit(f64::from_bits(0x7ff8000000000002)),
            col("i"),
            col("j"),
            binary(cast(col("i"), DataType::Float64), BinaryOp::Add, lit(1_i64)),
            binary(
                cast(col("i"), DataType::Decimal(12, 2)),
                BinaryOp::Add,
                lit(1_i64),
            ),
        ];
        let p = differential(&exprs, &batch);
        for pair in p.block.outputs.as_chunks::<2>().0 {
            assert_ne!(pair[0], pair[1]);
        }
        let out = p.eval(&batch).unwrap();
        assert!(matches!(out[0].get_scalar(0),ScalarValue::Float64(f) if f.is_sign_negative()));
        assert!(matches!(out[1].get_scalar(0),ScalarValue::Float64(f) if f.is_sign_positive()));
        assert_ne!(out[6].get_scalar(0), out[7].get_scalar(0));
        assert_ne!(out[8].data_type(), out[9].data_type());
    }

    #[test]
    fn guards_and_recovery_are_local_to_their_rows() {
        let ints = |v: &[ScalarValue]| Vector::from_scalars(&DataType::Int64, v).unwrap();
        let null = ScalarValue::Null(DataType::Int64);
        let batch = input(vec![
            (
                "a",
                ints(&[7_i64.into(), null.clone(), null.clone(), 9_i64.into()]),
            ),
            (
                "i",
                ints(&[0_i64.into(), 20_i64.into(), null, 0_i64.into()]),
            ),
        ]);
        let predicate = binary(quotient(), BinaryOp::Eq, lit(5_i64));
        let exprs = [
            searched(vec![(compare(BinaryOp::NotEq, 0), quotient())], lit(0_i64)),
            binary(
                compare(BinaryOp::NotEq, 0),
                BinaryOp::And,
                predicate.clone(),
            ),
            binary(compare(BinaryOp::Eq, 0), BinaryOp::Or, predicate),
            scalar_fn(ScalarFunc::Coalesce, vec![col("a"), quotient()]),
            Expr::Try(Box::new(quotient())),
            searched(vec![(compare(BinaryOp::Gt, 0), col("a"))], lit(9_i64)),
            Expr::Case {
                operand: Some(Box::new(col("i"))),
                when_then: vec![(lit(0_i64), lit(8_i64))],
                else_expr: Some(Box::new(quotient())),
                data_type: DataType::Null,
            },
        ];
        let p = differential(&exprs, &batch);
        assert!(matches!(root(&p, 1), Op::Guard(..)));
        assert!(matches!(root(&p, 3), Op::Coalesce(..)));
        assert!(matches!(
            root(&p, 5),
            Op::Case {
                simple: Some(_),
                ..
            }
        ));
        let out = p.eval(&batch).unwrap();
        assert_eq!(out[0].get_scalar(0), ScalarValue::Int64(0));
        assert_eq!(out[3].get_scalar(0), ScalarValue::Int64(7));
        assert!(out[4].is_null(0));
        assert_eq!(out[4].get_scalar(1), ScalarValue::Int64(5));
        let recovery = ExprCompiler::compile_one(&exprs[4], &batch.schema, None).unwrap();
        let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
        assert_eq!(
            recovery.eval_one(&batch, None).unwrap_err().code,
            ErrorCode::Cancelled
        );
    }

    fn order(e: &Expr, batch: &RowVector) -> (CompiledProgram, Vec<usize>) {
        let p = ExprCompiler::compile_filter(e, &batch.schema, None).unwrap();
        let filter = p.filter.as_ref().unwrap();
        let Plan::And(parts) = &filter.root_node().plan else {
            panic!("expected conjunction")
        };
        let costs = parts.iter().map(|&id| filter.nodes[id].cost).collect();
        (p, costs)
    }

    #[test]
    fn conjunction_costs_stop_at_each_fallible_barrier() {
        let batch = input(vec![
            ("i", Vector::new_constant(0_i64.into(), 3)),
            ("s", Vector::new_constant("abc".into(), 3)),
        ]);
        let like = scalar_fn(ScalarFunc::Like, vec![col("s"), lit("%abc%")]);
        let cheap = compare(BinaryOp::Eq, 5);
        let check = binary(quotient(), BinaryOp::Eq, lit(5_i64));
        let late = compare(BinaryOp::Eq, 999);
        assert_eq!(
            order(&binary(like.clone(), BinaryOp::And, cheap.clone()), &batch).1,
            [2, 10]
        );
        let guarded = binary(
            binary(compare(BinaryOp::NotEq, 0), BinaryOp::And, check.clone()),
            BinaryOp::And,
            late.clone(),
        );
        let (p, costs) = order(&guarded, &batch);
        assert_eq!(costs, [2, 20, 2]);
        assert!(p.eval_filter(&batch).unwrap().is_empty_selection());
        let (unguarded, costs) = order(&binary(check.clone(), BinaryOp::And, late), &batch);
        assert_eq!(costs, [20, 2]);
        assert_eq!(
            unguarded.eval_filter(&batch).unwrap_err().code,
            ErrorCode::DivisionByZero
        );
        let suffix = scalar_fn(ScalarFunc::Like, vec![col("s"), lit("%c")]);
        let mixed = [like, cheap, check, suffix, is_null(col("s"))]
            .into_iter()
            .reduce(|a, b| binary(a, BinaryOp::And, b))
            .unwrap();
        let (_, costs) = order(&mixed, &batch);
        assert_eq!(costs, [2, 10, 20, 1, 10]);
    }

    #[test]
    fn membership_tables_match_sql_equality_and_nulls() {
        let cases = vec![
            (vec![1_i64.into(), 2_i64.into(), 1_i64.into()], 3),
            ((-3..8).map(ScalarValue::Int64).collect(), 3),
            (
                [-1_000_000, 0, 1, 100, 1_000_000]
                    .map(ScalarValue::Int64)
                    .to_vec(),
                6,
            ),
            (
                (1..7).map(|v| ScalarValue::Decimal128(v, 12, 2)).collect(),
                6,
            ),
            (
                [-0.0, f64::NAN, 1.5, 2.5, 3.5]
                    .map(ScalarValue::Float64)
                    .to_vec(),
                6,
            ),
            (
                ["", "abc", "λ", "a", "abcd"]
                    .map(ScalarValue::from)
                    .to_vec(),
                6,
            ),
            ((1..7).map(|v| ScalarValue::Binary(vec![v])).collect(), 6),
            (
                (1..7)
                    .map(|v| ScalarValue::Variant(VariantValue::int(v)))
                    .collect(),
                6,
            ),
        ];
        for (keys, cost) in cases {
            let ty = keys[0].data_type();
            let mut rows = keys.clone();
            rows.push(ScalarValue::Null(ty.clone()));
            match &ty {
                DataType::Int64 => rows.push(99_i64.into()),
                DataType::Float64 => rows.extend([
                    ScalarValue::Float64(0.0),
                    ScalarValue::Float64(f64::from_bits(0x7ff8000000000005)),
                    ScalarValue::Float64(-33.0),
                ]),
                DataType::Utf8 => rows.push("other".into()),
                _ => {}
            }
            for v in encodings(&rows) {
                let batch = input(vec![("v", v)]);
                for negated in [false, true] {
                    for with_null in [false, true] {
                        let mut items: Vec<_> = keys.iter().cloned().map(lit).collect();
                        if with_null {
                            items.push(lit(ScalarValue::Null(ty.clone())));
                        }
                        let e = membership(col("v"), items, negated);
                        let p = differential(&[e.clone(), e], &batch);
                        let Op::LiteralIn(set) = root(&p, 0) else {
                            panic!("missing literal set for {ty}")
                        };
                        assert_eq!(set.cost(), cost);
                        assert_eq!(
                            set.dense(),
                            ty == DataType::Int64 && keys.len() > 4 && cost == 3
                        );
                        assert_eq!(p.block.outputs[0], p.block.outputs[1]);
                    }
                }
            }
        }
        assert!(
            CompiledInSet::try_new(
                &DataType::Int32,
                &[lit(ScalarValue::Decimal128(15, 2, 1))],
                false
            )
            .is_none()
        );
    }

    #[test]
    fn compiled_text_matchers_and_prefix_widths() {
        let values = [
            "λabc",
            "λabcd!",
            "hello there, world",
            "a_b",
            "ALPHA",
            "alpha",
            "ab",
            "",
        ]
        .into_iter()
        .map(ScalarValue::from)
        .chain([ScalarValue::Null(DataType::Utf8)])
        .collect::<Vec<_>>();
        let lower = scalar_fn(ScalarFunc::Lower, vec![col("s")]);
        let mut exprs = vec![
            scalar_fn(ScalarFunc::Like, vec![col("s"), lit("%ab%")]),
            scalar_fn(ScalarFunc::Like, vec![col("s"), lit("%ph%")]),
            scalar_fn(ScalarFunc::Like, vec![lower, lit("a%a")]),
            scalar_fn(ScalarFunc::Like, vec![col("s"), lit("a!_b"), lit("!")]),
            scalar_fn(ScalarFunc::Like, vec![col("s"), lit("%ab_c%")]),
            scalar_fn(ScalarFunc::RegexpMatches, vec![col("s"), lit("^a_b$")]),
            scalar_fn(
                ScalarFunc::RegexpMatches,
                vec![col("s"), lit("^a.*a$"), lit("i")],
            ),
            scalar_fn(
                ScalarFunc::RegexpExtract,
                vec![col("s"), lit("([ab]+)"), lit(1_i64)],
            ),
            scalar_fn(
                ScalarFunc::RegexpReplace,
                vec![col("s"), lit("(a)"), lit("<$1>"), lit("g")],
            ),
        ];
        for (k, key) in [(2_i64, "λa"), (4, "λabc"), (5, "hello")] {
            for negated in [false, true] {
                let source = scalar_fn(ScalarFunc::Substring, vec![col("s"), lit(1_i64), lit(k)]);
                for list in [
                    vec![lit(key), lit(key)],
                    vec![lit(key), lit(ScalarValue::Null(DataType::Utf8))],
                ] {
                    exprs.push(membership(source.clone(), list, negated));
                }
            }
        }
        for v in encodings(&values) {
            let batch = input(vec![("s", v)]);
            let p = differential(&exprs, &batch);
            for i in 0..5 {
                assert!(matches!(root(&p, i), Op::CompiledLike(_)));
            }
            for i in 5..9 {
                assert!(matches!(root(&p, i), Op::CompiledRegex(_)));
            }
            for i in 9..exprs.len() {
                assert!(matches!(root(&p, i), Op::ShortPrefixIn(..)));
            }
            for i in [0, 6, 9] {
                let e = &exprs[i];
                let p =
                    ExprCompiler::compile(&[e.clone(), e.clone()], &batch.schema, None).unwrap();
                assert_eq!(p.block.outputs[0], p.block.outputs[1]);
            }
        }
    }

    #[test]
    fn invalid_patterns_stay_lazy() {
        let batch = input(vec![(
            "s",
            Vector::from_scalars(
                &DataType::Utf8,
                &[ScalarValue::Null(DataType::Utf8), "abc".into()],
            )
            .unwrap(),
        )]);
        for e in [
            scalar_fn(ScalarFunc::Like, vec![col("s"), lit("a!"), lit("!")]),
            scalar_fn(ScalarFunc::Like, vec![col("s"), lit("a"), lit("!!")]),
            scalar_fn(ScalarFunc::RegexpMatches, vec![col("s"), lit("[")]),
            scalar_fn(
                ScalarFunc::RegexpMatches,
                vec![col("s"), lit("a"), lit("z")],
            ),
            scalar_fn(
                ScalarFunc::RegexpMatches,
                vec![col("s"), lit("x".repeat(4097))],
            ),
        ] {
            let p = ExprCompiler::compile_filter(&e, &batch.schema, None).unwrap();
            assert!(matches!(root(&p, 0), Op::ScalarFn(_)));
            for mask in [
                SelectivityVector::empty(2),
                SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false])),
            ] {
                assert!(p.eval_one(&batch, Some(&mask)).unwrap().is_null(0));
                assert!(
                    p.eval_filter_with_active(&batch, Some(&mask))
                        .unwrap()
                        .is_empty_selection()
                );
            }
            let checked = prepare_scalar_expr(&e, &batch.schema).unwrap();
            let expected = expr_eval::eval_expr(&checked, &batch).unwrap_err().code;
            assert_eq!(p.eval_one(&batch, None).unwrap_err().code, expected);
            assert_eq!(p.eval_filter(&batch).unwrap_err().code, expected);
        }
    }

    #[test]
    fn decimal_adjustments_and_variant_paths() {
        let decimal = |n| ScalarValue::Decimal128(n, 20, 0);
        let ty = DataType::Decimal(20, 0);
        let max = 10_i128.pow(20) - 1;
        let batch = input(vec![
            (
                "price",
                Vector::from_scalars(&ty, &[decimal(7), decimal(max)]).unwrap(),
            ),
            (
                "discount",
                Vector::from_scalars(&ty, &[decimal(0), decimal(-max)]).unwrap(),
            ),
            (
                "v",
                Vector::new_constant(
                    ScalarValue::Variant(
                        goose_ir::variant::parse_json(r#"{"a":{"b":9}}"#).unwrap(),
                    ),
                    2,
                ),
            ),
        ]);
        let adjustment = binary(lit(decimal(1)), BinaryOp::Sub, col("discount"));
        let product = binary(col("price"), BinaryOp::Mul, adjustment);
        let checked = prepare_scalar_expr(&product, &batch.schema).unwrap();
        let p = ExprCompiler::compile_one(&product, &batch.schema, None).unwrap();
        assert!(matches!(root(&p, 0), Op::AdjustedDecimalProduct(_)));
        let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false]));
        let ok = p.eval_one(&batch, Some(&mask)).unwrap();
        assert_values(
            &ok,
            &expr_eval::eval_expr_with_active(&checked, &batch, Some(&mask)).unwrap(),
            Some(&mask),
        );
        assert_eq!(
            p.eval_one(&batch, None).unwrap_err().code,
            ErrorCode::Overflow
        );
        assert_eq!(
            expr_eval::eval_expr(&checked, &batch).unwrap_err().code,
            ErrorCode::Overflow
        );
        let inner = scalar_fn(ScalarFunc::VariantGetField, vec![col("v"), lit("a")]);
        for func in [ScalarFunc::VariantGetField, ScalarFunc::VariantGetFieldStr] {
            let p = differential(&[scalar_fn(func, vec![inner.clone(), lit("b")])], &batch);
            assert!(matches!(root(&p, 0), Op::VariantFieldPath(..)));
        }
    }

    fn oracle_input(n: usize, dict: bool) -> RowVector {
        let strings = [
            "",
            "alpha",
            "ALPHA",
            "a_b",
            "A%",
            "beta",
            "alphabet soup",
            "λ",
            "37",
        ];
        let floats = [f64::NAN, -0.0, 0.0, -1.5, 2.5, f64::INFINITY];
        let indices = AlignedBuffer::from_fn(n, |i| (i * 17 % 137) as u32);
        let columns = ["id", "i", "d", "f", "s", "day_col", "ts"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| {
                let rows = (0..137)
                    .map(|r| {
                        let k = (r % 23) as i64 - 9;
                        let value = match i {
                            0 => ScalarValue::Int64(r as i64),
                            1 => ScalarValue::Int64(k),
                            2 => ScalarValue::Decimal128(i128::from(k) * 101, 12, 2),
                            3 => ScalarValue::Float64(floats[r % floats.len()]),
                            4 => ScalarValue::from(strings[r % strings.len()]),
                            5 => ScalarValue::Date32(k as i32),
                            _ => ScalarValue::TimestampMicros(k * 86_400_000_001),
                        };
                        if i != 0 && (r + i).is_multiple_of(11) {
                            ScalarValue::Null(value.data_type())
                        } else {
                            value
                        }
                    })
                    .collect::<Vec<_>>();
                let flat = Vector::from_scalars(&rows[0].data_type(), &rows).unwrap();
                let v = if dict {
                    Vector::Dictionary(DictionaryVector {
                        indices: indices.clone(),
                        values: Arc::new(flat),
                        nulls: None,
                    })
                } else {
                    flat.take(indices.as_slice())
                };
                (name, v)
            })
            .collect();
        input(columns)
    }

    fn oracle_catalog() -> Vec<Expr> {
        let add = |v| binary(v, BinaryOp::Add, lit(1_i64));
        let square = |x: Expr| binary(x.clone(), BinaryOp::Mul, x);
        let between = |expr, lo, hi, negated| Expr::Between {
            expr: Box::new(expr),
            low: Box::new(lo),
            high: Box::new(hi),
            negated,
        };
        let modulo = |n: i64, k: i64| {
            binary(
                binary(col("id"), BinaryOp::Mod, lit(n)),
                BinaryOp::NotEq,
                lit(k),
            )
        };
        let int = add(col("i"));
        let dec = add(col("d"));
        let lower = scalar_fn(ScalarFunc::Lower, vec![col("s")]);
        let mut exprs = vec![
            col("id"),
            int.clone(),
            square(int.clone()),
            binary(int.clone(), BinaryOp::Add, lit(2_i64)),
            add(cast(col("i"), DataType::Float64)),
            add(cast(col("i"), DataType::Decimal(12, 2))),
            dec.clone(),
            square(dec),
            col("f"),
            add(col("f")),
            binary(col("f"), BinaryOp::Eq, lit(0_i64)),
            binary(col("f"), BinaryOp::NotEq, col("f")),
            col("day_col"),
            col("ts"),
            binary(
                cast(col("day_col"), DataType::TimestampMicros),
                BinaryOp::LtEq,
                col("ts"),
            ),
            searched(
                vec![
                    (is_null(col("i")), lit(ScalarValue::Null(DataType::Int64))),
                    (compare(BinaryOp::Eq, 0), lit(0_i64)),
                    (compare(BinaryOp::NotEq, 0), quotient()),
                ],
                binary(lit(1_i64), BinaryOp::IntDiv, lit(0_i64)),
            ),
            searched(
                vec![
                    (is_null(col("s")), lit(0_i64)),
                    (binary(col("s"), BinaryOp::Eq, lit("")), lit(1_i64)),
                    (
                        binary(col("s"), BinaryOp::Eq, lit("37")),
                        cast(col("s"), DataType::Int64),
                    ),
                    (binary(col("s"), BinaryOp::NotEq, lit("")), lit(2_i64)),
                ],
                cast(lit("invalid"), DataType::Int64),
            ),
            binary(
                modulo(5, 1),
                BinaryOp::And,
                binary(
                    is_null(col("i")),
                    BinaryOp::Or,
                    binary(
                        binary(int.clone(), BinaryOp::GtEq, lit(-6_i64)),
                        BinaryOp::And,
                        binary(int, BinaryOp::Lt, lit(13_i64)),
                    ),
                ),
            ),
            membership(col("i"), vec![lit(0_i64), lit(1_i64)], false),
            membership(
                col("i"),
                (-3_i64..=10)
                    .map(lit)
                    .chain([lit(ScalarValue::Null(DataType::Int64))])
                    .collect(),
                false,
            ),
            membership(
                col("i"),
                [-1_000_000_i64, -79, 0, 11, 9999, 12345678]
                    .into_iter()
                    .map(lit)
                    .chain([lit(ScalarValue::Null(DataType::Int64))])
                    .collect(),
                false,
            ),
            membership(
                col("s"),
                vec![
                    lit(""),
                    lit("alpha"),
                    lit("λ"),
                    lit(ScalarValue::Null(DataType::Utf8)),
                ],
                false,
            ),
            between(col("i"), lit(-3_i64), lit(5_i64), false),
            between(col("i"), lit(0_i64), lit(9_i64), true),
            between(
                col("d"),
                lit(ScalarValue::Decimal128(-201, 3, 2)),
                lit(ScalarValue::Decimal128(303, 3, 2)),
                false,
            ),
            binary(
                modulo(4, 2),
                BinaryOp::And,
                binary(
                    binary(
                        between(col("i"), lit(-5_i64), lit(10_i64), false),
                        BinaryOp::Or,
                        scalar_fn(ScalarFunc::Like, vec![lower.clone(), lit("a%")]),
                    ),
                    BinaryOp::Or,
                    is_null(col("i")),
                ),
            ),
            between(col("i"), lit(-3_i64), col("id"), false),
            binary(col("i"), BinaryOp::IsDistinctFrom, col("id")),
            membership(col("id"), vec![col("i"), lit(0_i64)], true),
            goose_ir::is_not_null(col("i")),
            goose_ir::try_cast(col("s"), DataType::Int64),
            goose_ir::unary(UnaryOp::Neg, col("i")),
        ];
        for source in [col("s"), lower] {
            for pattern in ["a%", "%ta", "%pha%", ""] {
                exprs.push(scalar_fn(
                    ScalarFunc::Like,
                    vec![source.clone(), lit(pattern)],
                ));
            }
            let pattern = if matches!(source, Expr::Column { .. }) {
                "a!_b"
            } else {
                "a!%"
            };
            exprs.push(scalar_fn(
                ScalarFunc::Like,
                vec![source, lit(pattern), lit("!")],
            ));
        }
        exprs
    }

    #[test]
    fn projection_and_selection_catalog_across_bitmap_boundaries() {
        let exprs = oracle_catalog();
        for size in [0, 1, 7, 64, 137, 4096] {
            for dict in [false, true] {
                let batch = oracle_input(size, dict);
                differential(&exprs, &batch);
            }
        }
    }

    #[test]
    fn error_catalog_compares_selected_and_excluded_failures() {
        let decimal = DataType::Decimal(38, 2);
        let cases = [
            (
                quotient(),
                binary(
                    binary(col("id"), BinaryOp::Mod, lit(5_i64)),
                    BinaryOp::NotEq,
                    lit(1_i64),
                ),
                ErrorCode::DivisionByZero,
            ),
            (
                cast(col("s"), DataType::Int64),
                binary(col("s"), BinaryOp::Eq, lit("alpha")),
                ErrorCode::TypeMismatch,
            ),
            (
                binary(col("i"), BinaryOp::Add, lit(i64::MAX)),
                compare(BinaryOp::Gt, 0),
                ErrorCode::Overflow,
            ),
            (
                binary(
                    cast(col("d"), decimal.clone()),
                    BinaryOp::Add,
                    cast(lit("999999999999999999999999999999999999.99"), decimal),
                ),
                binary(col("d"), BinaryOp::Gt, lit(0_i64)),
                ErrorCode::Overflow,
            ),
        ];
        for dict in [false, true] {
            let batch = oracle_input(4096, dict);
            for (e, pred, code) in &cases {
                let predicate = prepare_scalar_expr(pred, &batch.schema).unwrap();
                let sel = expr_eval::eval_filter(&predicate, &batch).unwrap();
                let checked = prepare_scalar_expr(e, &batch.schema).unwrap();
                let p = ExprCompiler::compile_one(e, &batch.schema, None).unwrap();
                assert_eq!(
                    expr_eval::eval_expr_with_active(&checked, &batch, Some(&sel))
                        .unwrap_err()
                        .code,
                    *code
                );
                assert_eq!(p.eval_one(&batch, Some(&sel)).unwrap_err().code, *code);
                let empty = SelectivityVector::empty(batch.num_rows);
                assert!(p.eval_one(&batch, Some(&empty)).is_ok());
            }
        }
    }

    #[test]
    fn mixed_product_recovery_checks_deadline_and_output_type() {
        let batch = input(vec![
            ("i", Vector::new_constant(ScalarValue::Int64(i64::MAX), 2)),
            (
                "u",
                Vector::from_scalars(&DataType::UInt64, &[1_u64.into(), u64::MAX.into()]).unwrap(),
            ),
        ]);
        let expr = Expr::Try(Box::new(binary(col("i"), BinaryOp::Mul, col("u"))));
        let p = ExprCompiler::compile_one(&expr, &batch.schema, None).unwrap();
        let out = p.eval_one(&batch, None).unwrap();
        assert_eq!(out.data_type(), DataType::Decimal(20, 0));
        assert_eq!(
            out.get_scalar(0),
            ScalarValue::Decimal128(i128::from(i64::MAX), 20, 0)
        );
        assert!(out.is_null(1));
        let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
        assert_eq!(
            p.eval_one(&batch, None).unwrap_err().code,
            ErrorCode::Cancelled
        );
    }

    #[test]
    fn shared_pattern_does_not_merge_different_inputs() {
        let batch = input(vec![
            ("a", Vector::new_constant("hit".into(), 3)),
            ("b", Vector::new_constant("miss".into(), 3)),
        ]);
        let pred = |name: &str| scalar_fn(ScalarFunc::Like, vec![col(name), lit("h%")]);
        let different = binary(pred("a"), BinaryOp::And, pred("b"));
        let repeated = binary(pred("a"), BinaryOp::And, pred("a"));
        let (both, costs) = order(&different, &batch);
        assert_eq!(costs, [10, 10]);
        assert!(both.eval_filter(&batch).unwrap().is_empty_selection());
        let (one, costs) = order(&repeated, &batch);
        assert_eq!(costs, [10]);
        assert_eq!(one.eval_filter(&batch).unwrap().active_count(), 3);
    }

    #[test]
    fn narrow_decimal_slots_are_shared_by_fused_and_regular_consumers() {
        let ty = DataType::Decimal(12, 2);
        let schema = Arc::new(Schema::new(vec![Field::new("d", ty.clone(), true)]));
        let v = Vector::from_scalars(&DataType::Int64, &[25_i64.into(), 75_i64.into()]).unwrap();
        let batch = RowVector::new(schema, vec![Arc::new(v)]).unwrap();
        let adjust = binary(
            lit(ScalarValue::Decimal128(100, 3, 2)),
            BinaryOp::Sub,
            col("d"),
        );
        let factor = binary(
            col("d"),
            BinaryOp::Add,
            lit(ScalarValue::Decimal128(5, 2, 2)),
        );
        let product = binary(factor, BinaryOp::Mul, adjust);
        let p = differential(&[product.clone(), product, col("d"), col("d")], &batch);
        assert!(matches!(root(&p, 0), Op::AdjustedDecimalProduct(_)));
        let out = p.eval(&batch).unwrap();
        assert!(Arc::ptr_eq(&out[0], &out[1]));
        assert!(Arc::ptr_eq(&out[2], &out[3]));
        assert_eq!(out[2].data_type(), ty);
    }

    #[test]
    fn nested_simple_case_preserves_projected_frame_filter_short_circuit() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pick", DataType::Boolean, true),
            Field::new("b", DataType::Boolean, true),
            Field::new("x", DataType::Int64, true),
        ]));
        let batch = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Boolean,
                        &[ScalarValue::Boolean(true), ScalarValue::Boolean(false)],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Boolean,
                        &[
                            ScalarValue::Null(DataType::Boolean),
                            ScalarValue::Boolean(false),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[ScalarValue::Int64(i64::MAX), ScalarValue::Int64(0)],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let inner = Expr::Case {
            operand: None,
            when_then: vec![(
                binary(
                    col("b"),
                    BinaryOp::And,
                    binary(binary(col("x"), BinaryOp::Add, lit(1_i64)), BinaryOp::Gt, lit(0_i64)),
                ),
                lit(1_i64),
            )],
            else_expr: Some(Box::new(lit(2_i64))),
            data_type: DataType::Int64,
        };
        let outer = Expr::Case {
            operand: None,
            when_then: vec![(col("pick"), inner)],
            else_expr: Some(Box::new(lit(3_i64))),
            data_type: DataType::Int64,
        };
        let prog = ExprCompiler::compile_one(&outer, &schema, None).unwrap();
        let actual = prog.eval_one(&batch, None).unwrap();
        let expected = expr_eval::eval_expr(&outer, &batch).unwrap();
        assert_eq!(values(&actual), values(&expected));
        assert_eq!(
            values(&actual),
            vec![ScalarValue::Int64(2), ScalarValue::Int64(3)]
        );
    }

    #[test]
    fn case_concat_preserves_physically_distinct_variant_constants() {
        use goose_ir::VariantValue;

        let schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Boolean, false),
            Field::new("q", DataType::Boolean, false),
        ]));
        let batch = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Boolean,
                        &[ScalarValue::Boolean(true), ScalarValue::Boolean(false)],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Boolean,
                        &[ScalarValue::Boolean(false), ScalarValue::Boolean(true)],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let v_int = lit(ScalarValue::Variant(VariantValue::int(2)));
        let v_float = lit(ScalarValue::Variant(VariantValue::float(2.0)));
        let simple = Expr::Case {
            operand: None,
            when_then: vec![(col("p"), v_int.clone())],
            else_expr: Some(Box::new(v_float.clone())),
            data_type: DataType::Variant,
        };
        let multi = Expr::Case {
            operand: None,
            when_then: vec![(col("p"), v_int), (col("q"), v_float)],
            else_expr: None,
            data_type: DataType::Variant,
        };
        for expr in [simple, multi] {
            let typeof_expr = goose_ir::scalar_fn(ScalarFunc::VariantTypeof, vec![expr]);
            let prog = ExprCompiler::compile_one(&typeof_expr, &schema, None).unwrap();
            let out = prog.eval_one(&batch, None).unwrap();
            assert_eq!(
                values(&out),
                vec![
                    ScalarValue::Utf8("integer".into()),
                    ScalarValue::Utf8("float".into()),
                ]
            );
        }
    }

    #[test]
    fn public_text_matchers_reject_non_text_constants_and_bad_mask_lengths() {
        use goose_function::CompiledLikeMatcher;
        use goose_function::CompiledRegexMatcher;

        let like = CompiledLikeMatcher::try_new("a%", None, false).unwrap();
        let lit_regex =
            CompiledRegexMatcher::try_new(ScalarFunc::RegexpMatches, "abc", "", None).unwrap();
        let full_regex =
            CompiledRegexMatcher::try_new(ScalarFunc::RegexpMatches, "a+", "", None).unwrap();

        let bad_const = Vector::new_constant(ScalarValue::Int64(42), 2);
        for res in [
            like.eval(&bad_const, None),
            lit_regex.eval(&bad_const, None),
            full_regex.eval(&bad_const, None),
        ] {
            assert_eq!(res.unwrap_err().code, ErrorCode::TypeMismatch);
        }

        let text = Vector::from_scalars(
            &DataType::Utf8,
            &[ScalarValue::Utf8("aa".into()), ScalarValue::Utf8("bb".into())],
        )
        .unwrap();
        let bad_mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true]));
        for res in [
            like.eval(&text, Some(&bad_mask)),
            lit_regex.eval(&text, Some(&bad_mask)),
            full_regex.eval(&text, Some(&bad_mask)),
        ] {
            assert_eq!(res.unwrap_err().code, ErrorCode::InvalidSql);
        }
    }

    #[test]
    fn deep_or_chain_flattens_and_short_circuits_in_order() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let batch = RowVector::new(
            Arc::clone(&schema),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &[ScalarValue::Int64(0), ScalarValue::Int64(499)],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let mut pred = binary(col("n"), BinaryOp::Eq, lit(0_i64));
        for i in 1..500_i64 {
            pred = binary(pred, BinaryOp::Or, binary(col("n"), BinaryOp::Eq, lit(i)));
        }
        let prog = ExprCompiler::compile_filter(&pred, &schema, None).unwrap();
        let cloned = prog.clone();
        let Some(filter) = &cloned.filter else {
            panic!("expected compiled filter");
        };
        let filter::Plan::Or(disjuncts) = &filter.root_node().plan else {
            panic!("expected flat Plan::Or");
        };
        assert_eq!(disjuncts.len(), 500);
        assert_eq!(cloned.eval_filter(&batch).unwrap().to_indices(), vec![0, 1]);

        // Alternating deep AND/OR predicates stay flat in the arena with O(1) drop/clone depth.
        let mut alt = binary(col("n"), BinaryOp::Eq, lit(0_i64));
        for i in 1..400_i64 {
            let leaf = binary(col("n"), BinaryOp::GtEq, lit(0_i64));
            let op = if i % 2 == 0 {
                BinaryOp::Or
            } else {
                BinaryOp::And
            };
            alt = binary(alt, op, leaf);
        }
        let alt_prog = ExprCompiler::compile_filter(&alt, &schema, None).unwrap();
        let alt_clone = alt_prog.clone();
        assert_eq!(
            alt_clone.eval_filter(&batch).unwrap().to_indices(),
            vec![0, 1]
        );
    }

    #[test]
    fn decimal_precision_guard_only_checks_computed_slots_and_sparse_dict_refs() {
        let dec2 = DataType::Decimal(2, 0);
        let schema = Arc::new(Schema::new(vec![
            Field::new("d1", dec2.clone(), false),
            Field::new("d2", dec2.clone(), false),
        ]));
        let exprs = [binary(col("d1"), BinaryOp::Add, col("d1")), col("d2")];
        let program = ExprCompiler::compile(&exprs, &schema, None).unwrap();
        assert_eq!(program.decimal_bound_slots, vec![(0, 2)]);

        // Passthrough column `d2` is not scanned even when out of contract.
        let passthrough_batch = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&[1i128, 2]),
                    precision: 2,
                    scale: 0,
                    nulls: None,
                })),
                Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&[1000i128, 2000]),
                    precision: 2,
                    scale: 0,
                    nulls: None,
                })),
            ],
        )
        .unwrap();
        assert!(program.matches_batch_schema(&passthrough_batch));

        // Sparse dictionary checks only referenced non-null entries when values.len() > indices.len().
        let mut dict_vals = vec![1000i128; 100];
        dict_vals[0] = 5;
        let dict_backing = Arc::new(Vector::Flat(FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&dict_vals),
            precision: 2,
            scale: 0,
            nulls: None,
        }));
        let valid_sparse = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::Dictionary(DictionaryVector {
                    values: Arc::clone(&dict_backing),
                    indices: AlignedBuffer::from_slice(&[0u32, 1]),
                    nulls: Some(Bitmap::from_bools(&[true, false])),
                })),
                Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&[1i128, 2]),
                    precision: 2,
                    scale: 0,
                    nulls: None,
                })),
            ],
        )
        .unwrap();
        assert!(program.matches_batch_schema(&valid_sparse));

        let invalid_sparse = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::Dictionary(DictionaryVector {
                    values: Arc::clone(&dict_backing),
                    indices: AlignedBuffer::from_slice(&[0u32, 1]),
                    nulls: None,
                })),
                Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&[1i128, 2]),
                    precision: 2,
                    scale: 0,
                    nulls: None,
                })),
            ],
        )
        .unwrap();
        assert!(!program.matches_batch_schema(&invalid_sparse));

        // Nested sparse dictionaries follow only referenced codes without scanning unreferenced entries.
        let inner_dict = Arc::new(Vector::Dictionary(DictionaryVector {
            values: dict_backing,
            indices: AlignedBuffer::from_slice(&[0u32, 1, 2, 3, 4]),
            nulls: None,
        }));
        let valid_nested = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::Dictionary(DictionaryVector {
                    values: Arc::clone(&inner_dict),
                    indices: AlignedBuffer::from_slice(&[0u32, 1]),
                    nulls: Some(Bitmap::from_bools(&[true, false])),
                })),
                Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&[1i128, 2]),
                    precision: 2,
                    scale: 0,
                    nulls: None,
                })),
            ],
        )
        .unwrap();
        assert!(program.matches_batch_schema(&valid_nested));

        let invalid_nested = RowVector::new(
            schema,
            vec![
                Arc::new(Vector::Dictionary(DictionaryVector {
                    values: inner_dict,
                    indices: AlignedBuffer::from_slice(&[0u32, 1]),
                    nulls: None,
                })),
                Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&[1i128, 2]),
                    precision: 2,
                    scale: 0,
                    nulls: None,
                })),
            ],
        )
        .unwrap();
        assert!(!program.matches_batch_schema(&invalid_nested));
    }
}
