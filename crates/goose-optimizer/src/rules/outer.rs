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

//! Reduce outer joins only when a dominating condition cannot pass a null-extended row.
use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::col_ref;
use goose_ir::properties::direct_slot;

use super::bindings::slot;
use super::bindings::total;

#[stacksafe::stacksafe]
fn strict(e: &Expr, s: &dyn Fn(&Expr) -> bool) -> bool {
    match e {
        Expr::Column { .. } => s(e),
        Expr::InList { expr, list, .. } => !list.is_empty() && strict(expr, s),
        // A NULL bound can be masked by FALSE on the other comparison.
        Expr::Between { expr, .. } => strict(expr, s),
        Expr::ScalarFunction { func, args, .. } => {
            use ScalarFunc::*;
            match func {
                Coalesce => args
                    .iter()
                    .all(|arg| matches!(arg, Expr::Literal(v) if v.is_null()) || strict(arg, s)),
                // The binary || operator binds to ConcatStrict. CONCAT skips NULLs.
                ConcatStrict | Like | Lower | Upper | Trim | Ltrim | Rtrim | Substring
                | StartsWith | EndsWith | Contains | Length | Replace | SplitPart
                | RegexpMatches | RegexpExtract | DateTrunc | DatePart | ExtractYear
                | ExtractMonth | ExtractDay | ExtractEpoch | Abs | Ceil | Floor | Round | Sqrt
                | Ln | Log10 | Exp | Power | JsonExtractScalar | JsonExtract => {
                    args.iter().any(|arg| strict(arg, s))
                }
                _ => false,
            }
        }
        Expr::TryCast { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Alias { expr, .. }
        | Expr::UnaryExpr { expr, .. } => strict(expr, s),
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_arithmetic() || op.is_comparison() => strict(left, s) || strict(right, s),
        Expr::Case {
            when_then,
            else_expr,
            ..
        } => {
            let mut references_side = false;
            for result in when_then
                .iter()
                .map(|(_, then)| then)
                .chain(else_expr.as_deref())
            {
                if matches!(result, Expr::Literal(v) if v.is_null()) {
                    continue;
                }
                if !strict(result, s) {
                    return false;
                }
                references_side = true;
            }
            references_side
        }
        _ => false,
    }
}
#[stacksafe::stacksafe]
fn rejects(e: &Expr, s: &dyn Fn(&Expr) -> bool) -> bool {
    match e {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => rejects(left, s) || rejects(right, s),
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } => rejects(left, s) && rejects(right, s),
        Expr::Literal(ScalarValue::Boolean(false) | ScalarValue::Null(_)) => true,
        Expr::InList {
            expr,
            list,
            negated: false,
        } if list.is_empty() => strict(expr, s),
        Expr::IsNotNull(e) => strict(e, s),
        Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr,
            ..
        } => match expr.as_ref() {
            Expr::IsNull(inner) => strict(inner, s),
            _ => strict(expr, s),
        },
        Expr::Case {
            operand: None,
            when_then,
            else_expr,
            ..
        } => {
            when_then
                .iter()
                .all(|(when, then)| rejects(when, s) || rejects(then, s))
                && else_expr.as_deref().is_none_or(|e| rejects(e, s))
        }
        _ => strict(e, s),
    }
}

/// Resolve output slots positionally. An alias can change every ID and name,
/// while a column projection can also reorder, duplicate or omit slots.
pub(super) fn projected_join(mut plan: &LogicalPlan) -> Option<(&LogicalPlan, Vec<usize>)> {
    if !matches!(
        plan,
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(_),
            ..
        } | LogicalPlan::Project { .. }
    ) {
        return None;
    }
    let mut slots: Vec<_> = (0..plan.schema_ref().len()).collect();
    loop {
        match plan {
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } if exprs.len() == schema.len() => {
                let source = input.schema_ref();
                let step = exprs
                    .iter()
                    .map(|e| direct_slot(e, &source))
                    .collect::<Option<Vec<_>>>()?;
                for i in &mut slots {
                    *i = step[*i];
                }
                plan = input;
            }
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(_),
                ..
            } => return Some((plan, slots)),
            _ => return None,
        }
    }
}

// Removing a padded row skips evaluation of the whole predicate, including
// CASE conditions and siblings of the expression proving null rejection.
fn safe_on_padding(expr: &Expr, schema: &Schema, side: &dyn Fn(&Expr) -> bool) -> bool {
    if total(expr, schema) {
        return true;
    }
    // These string kernels are fallible on real values, but produce NULL
    // without processing text on a NULL input. Check eager arguments too.
    let padded = goose_ir::transform_expr_up_infallible(expr.clone(), &mut |node| {
        if let Expr::ScalarFunction {
            func,
            args,
            data_type,
        } = &node
            && matches!(
                (func, args.as_slice()),
                (ScalarFunc::Lower | ScalarFunc::Upper, [_])
                    | (ScalarFunc::ConcatStrict | ScalarFunc::Like, [_, _])
            )
            && (strict(&args[0], side)
                || (*func == ScalarFunc::ConcatStrict && strict(&args[1], side)))
            && args.iter().all(|arg| total(arg, schema))
        {
            return Transformed::yes(Expr::Literal(ScalarValue::Null(data_type.clone())));
        }
        Transformed::no(node)
    });
    padded.transformed && total(&padded.data, schema)
}

fn strengthen<'a>(
    mut plan: &mut LogicalPlan,
    keys: impl Iterator<Item = &'a Expr> + Clone,
    predicate: Option<(&Expr, &Schema, usize)>,
) -> bool {
    let Some((
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(join_type),
            schema,
            ..
        },
        slots,
    )) = projected_join(plan)
    else {
        return false;
    };
    if !matches!(join_type, JoinType::Left | JoinType::Right | JoinType::Full) {
        return false;
    }
    let (ls, rs) = (left.schema_ref(), right.schema_ref());
    if schema.len() != ls.len() + rs.len()
        || ls
            .fields
            .iter()
            .any(|f| rs.index_of_id(f.column_id()).is_some())
    {
        return false;
    }
    // Resolve against the entire evaluation schema before testing membership.
    // Looking up an unbound name on one side alone could capture the wrong column.
    let output = plan.schema_ref();
    let condition = |right: bool| {
        let belongs = |i: usize| slots.get(i).is_some_and(|&i| (i >= ls.len()) == right);
        let key_side = |e: &Expr| slot(e, &output).is_some_and(belongs);
        if !keys
            .clone()
            .all(|key| safe_on_padding(key, &output, &key_side))
        {
            return false;
        }
        // A strict hash key precludes a match before the residual is evaluated.
        keys.clone().any(|key| strict(key, &key_side))
            || predicate.is_some_and(|(pred, input, offset)| {
                let side = |e: &Expr| {
                    slot(e, input)
                        .and_then(|i| i.checked_sub(offset))
                        .is_some_and(belongs)
                };
                rejects(pred, &side) && safe_on_padding(pred, input, &side)
            })
    };
    let l = *join_type != JoinType::Left && condition(false);
    let r = *join_type != JoinType::Right && condition(true);
    let next = match (*join_type, l, r) {
        (JoinType::Left, _, true) | (JoinType::Right, true, _) | (JoinType::Full, true, true) => {
            JoinType::Inner
        }
        (JoinType::Full, true, false) => JoinType::Left,
        (JoinType::Full, false, true) => JoinType::Right,
        _ => return false,
    };
    while let LogicalPlan::Project { input, .. } = plan {
        plan = input;
    }
    let LogicalPlan::Join {
        kind: goose_ir::JoinKind::Regular(join_type),
        ..
    } = plan
    else {
        unreachable!()
    };
    *join_type = next;
    true
}

pub(super) fn rewrite(mut p: LogicalPlan) -> Transformed<LogicalPlan> {
    if let Some(plan) = inner_below_left(&p) {
        return Transformed::yes(plan);
    }
    let changed = match &mut p {
        LogicalPlan::Filter { input, predicate } => {
            let schema = input.schema();
            strengthen(input, std::iter::empty(), Some((predicate, &schema, 0)))
        }
        LogicalPlan::Join {
            left,
            right,
            condition,
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            schema,
        } => {
            let (ls, rs) = (left.schema_ref(), right.schema_ref());
            let (on, filter) =
                super::bindings::split_join_condition_infallible(condition.as_ref(), &ls, &rs);
            let offset = ls.len();
            drop((ls, rs));
            let l = strengthen(
                left,
                on.iter().map(|(e, _)| e),
                filter.as_ref().map(|e| (e, &*schema, 0)),
            );
            let r = strengthen(
                right,
                on.iter().map(|(_, e)| e),
                filter.as_ref().map(|e| (e, &*schema, offset)),
            );
            l || r
        }
        _ => false,
    };
    Transformed {
        data: p,
        transformed: changed,
    }
}

struct ProjectedLeft<'a> {
    a: &'a LogicalPlan,
    b: &'a LogicalPlan,
    condition: Option<&'a Expr>,
    ab: &'a Schema,
    slot_map: Vec<usize>,
}

fn unwrap_projected_left(plan: &LogicalPlan) -> Option<ProjectedLeft<'_>> {
    let (plan, slot_map) = projected_join(plan)?;
    let LogicalPlan::Join {
        left: a,
        right: b,
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: outer_condition,
        schema: ab,
    } = plan
    else {
        return None;
    };
    Some(ProjectedLeft {
        a,
        b,
        condition: outer_condition.as_ref(),
        ab,
        slot_map,
    })
}

// Rebind references to the original slot's exact field name before changing
// either input. This also prevents a qualifier fallback from capturing a new field.
fn inner_below_left(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition,
        schema,
    } = plan
    else {
        return None;
    };
    let (on, _) = super::bindings::split_join_condition_infallible(
        condition.as_ref(),
        &left.schema_ref(),
        &right.schema_ref(),
    );
    if on.is_empty() {
        return None;
    }
    push_inner_below_left_side(left, right, true, condition.as_ref(), schema)
        .or_else(|| push_inner_below_left_side(right, left, false, condition.as_ref(), schema))
}

fn column_at(schema: &Schema, i: usize) -> Option<Expr> {
    let e = col_ref(schema.fields.get(i)?);
    (slot(&e, schema) == Some(i)).then_some(e)
}

fn push_inner_below_left_side(
    outer_side: &LogicalPlan,
    c: &LogicalPlan,
    left_is_outer: bool,
    condition: Option<&Expr>,
    schema: &Schema,
) -> Option<LogicalPlan> {
    use super::bindings::map_columns;

    let ProjectedLeft {
        a,
        b,
        condition: outer_condition,
        ab,
        slot_map,
    } = unwrap_projected_left(outer_side)?;
    let proj_schema = outer_side.schema();
    let (sa, sb, sc) = (a.schema(), b.schema(), c.schema());
    let expected_schema = if left_is_outer {
        proj_schema.merge(&sc)
    } else {
        sc.merge(&proj_schema)
    };
    let ac = sa.merge(&sc);
    let b_out = Schema::new(ab.fields.get(sa.len()..)?.to_vec());
    let acb = ac.merge(&b_out);
    if expected_schema != *schema
        || ab.len() != sa.len() + sb.len()
        || ab.fields[..sa.len()] != sa.fields
        || ab.fields[sa.len()..]
            .iter()
            .zip(&sb.fields)
            .any(|(out, input)| {
                out.column_id() != input.column_id() || out.data_type != input.data_type
            })
        || acb
            .fields
            .iter()
            .map(goose_ir::Field::column_id)
            .collect::<std::collections::HashSet<_>>()
            .len()
            != acb.len()
    {
        return None;
    }

    // Recheck each emitted reference in its new scope. ID-less references
    // can become ambiguous after C moves alongside A.
    let bind = |e: &Expr, from: &Schema, to: &Schema, remap: &dyn Fn(usize) -> Option<usize>| {
        if !total(e, from) {
            return None;
        }
        map_columns(e, |v| column_at(to, remap(slot(v, from)?)?))
    };
    let preserved = |i: usize| (slot_map[i] < sa.len()).then_some(slot_map[i]);
    let inner_condition = match condition {
        Some(e) => Some(bind(e, schema, &ac, &|i| {
            if left_is_outer {
                if i < proj_schema.len() {
                    preserved(i)
                } else {
                    Some(sa.len() + i - proj_schema.len())
                }
            } else if i < sc.len() {
                Some(sa.len() + i)
            } else {
                preserved(i - sc.len())
            }
        })?),
        None => None,
    };
    let shifted = |i: usize| if i < sa.len() { i } else { i + sc.len() };
    let left_condition = match outer_condition {
        Some(e) => Some(bind(e, &sa.merge(&sb), &acb, &|i| Some(shifted(i)))?),
        None => None,
    };
    let projected = slot_map.iter().map(|&i| column_at(&acb, shifted(i)));
    let other = (0..sc.len()).map(|i| column_at(&acb, sa.len() + i));
    let exprs = if left_is_outer {
        projected.chain(other).collect::<Option<_>>()?
    } else {
        other.chain(projected).collect::<Option<_>>()?
    };
    let inner = LogicalPlan::Join {
        left: Box::new(a.clone()),
        right: Box::new(c.clone()),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: inner_condition,
        schema: ac,
    };
    let outer = LogicalPlan::Join {
        left: Box::new(inner),
        right: Box::new(b.clone()),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: left_condition,
        schema: acb,
    };
    Some(LogicalPlan::Project {
        input: Box::new(outer),
        exprs,
        schema: schema.clone(),
    })
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::col;
    use goose_ir::lit;

    use super::*;
    #[test]
    fn null_extension_survives_empty_not_in_and_disjunction() {
        let side = Schema::new(vec![Field::new("nullable_side", DataType::Int64, true)]);
        let side = |e: &Expr| slot(e, &side).is_some();
        let value = Box::new(col("nullable_side"));
        let membership = |list, negated| Expr::InList {
            expr: value.clone(),
            list,
            negated,
        };
        assert!(!rejects(&membership(vec![], true), &side));
        assert!(rejects(&membership(vec![], false), &side));
        assert!(rejects(&membership(vec![lit(1i64)], true), &side));
        assert!(!rejects(
            &Expr::BinaryExpr {
                left: Box::new(Expr::IsNotNull(value)),
                op: BinaryOp::Or,
                right: Box::new(Expr::IsNull(Box::new(col("other_side")))),
                data_type: DataType::Boolean,
            },
            &side
        ));
    }

    fn test_scan(name: &str, cols: &[&str]) -> LogicalPlan {
        let fields = cols
            .iter()
            .map(|c| Field::new(*c, DataType::Int64, false).with_id(goose_ir::next_column_id()))
            .collect();
        LogicalPlan::TableScan(goose_ir::TableScanSpec::new(name, Schema::new(fields)))
    }

    fn test_join(
        left: LogicalPlan,
        right: LogicalPlan,
        join_type: JoinType,
        on: Vec<(Expr, Expr)>,
        filter: Option<Expr>,
    ) -> LogicalPlan {
        let mut r_schema = right.schema();
        if matches!(join_type, JoinType::Left | JoinType::Full) {
            for f in &mut r_schema.fields {
                f.nullable = true;
            }
        }
        let schema = left.schema().merge(&r_schema);
        goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(join_type),
            condition: goose_ir::join_condition(on, filter),
            schema,
        })
    }

    #[test]
    fn inner_below_left_pushes_through_project_and_symmetric_side() {
        let a = test_scan("a", &["a_k", "a_d", "a_i"]);
        let b = test_scan("b", &["b_k", "b_v"]);
        let d = test_scan("d", &["d_k"]);
        let item = test_scan("item", &["i_k"]);

        // First push wraps Left in a column-reordering Project.
        let ab = test_join(a, b, JoinType::Left, vec![(col("a_k"), col("b_k"))], None);
        let ab_with_d = test_join(ab, d, JoinType::Inner, vec![(col("a_d"), col("d_k"))], None);
        let first = rewrite(ab_with_d);
        assert!(first.transformed);
        assert!(matches!(first.data, LogicalPlan::Project { .. }));

        // Second inner join (`item`) sits above `Project(Left(Inner(a, d), b))` on the right.
        let with_item_right = test_join(
            first.data.clone(),
            item.clone(),
            JoinType::Inner,
            vec![(col("a_i"), col("i_k"))],
            None,
        );
        let second = rewrite(with_item_right.clone());
        assert!(second.transformed);
        assert_eq!(second.data.schema(), with_item_right.schema());
        let LogicalPlan::Project { input, .. } = &second.data else {
            panic!("expected top Project after pushing item below Left");
        };
        let LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            left,
            ..
        } = input.as_ref()
        else {
            panic!("expected Left join under top Project");
        };
        assert!(
            matches!(
                left.as_ref(),
                LogicalPlan::Join {
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                    left: il,
                    right: ir,
                    condition,
                    ..
                } if {
                    let (on, _) = crate::rules::bindings::split_join_condition_infallible(
                        condition.as_ref(),
                        &il.schema_ref(),
                        &ir.schema_ref(),
                    );
                    on.len() == 1 && on[0].0.to_string() == "a_i" && on[0].1.to_string() == "i_k"
                }
            ),
            "expected item inner join pushed below Left, got: {left:?}"
        );

        // Symmetric orientation: `Inner(item, Project(Left(Inner(a, d), b)))`.
        let with_item_left = test_join(
            item,
            first.data,
            JoinType::Inner,
            vec![(col("i_k"), col("a_i"))],
            None,
        );
        let sym = rewrite(with_item_left.clone());
        assert!(sym.transformed);
        assert_eq!(sym.data.schema(), with_item_left.schema());
        let LogicalPlan::Project { input, .. } = &sym.data else {
            panic!("expected top Project after symmetric push");
        };
        assert!(matches!(
            input.as_ref(),
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Left),
                ..
            }
        ));
    }

    #[test]
    fn inner_below_left_rejects_nullable_side_coalesce_and_is_null() {
        let a = test_scan("a", &["a_k", "a_i"]);
        let b = test_scan("b", &["b_k", "b_v"]);
        let d = test_scan("d", &["d_k"]);
        let c = test_scan("c", &["c_k", "c_v"]);

        let ab = test_join(a, b, JoinType::Left, vec![(col("a_k"), col("b_k"))], None);
        let projected_left = rewrite(test_join(
            ab,
            d,
            JoinType::Inner,
            vec![(col("a_k"), col("d_k"))],
            None,
        ))
        .data;
        assert!(matches!(projected_left, LogicalPlan::Project { .. }));

        // 1. Inner ON touches nullable-side column via COALESCE(b_v, 0) = c_v.
        let coalesce_on = test_join(
            projected_left.clone(),
            c.clone(),
            JoinType::Inner,
            vec![(
                Expr::ScalarFunction {
                    func: goose_ir::ScalarFunc::Coalesce,
                    args: vec![col("b_v"), lit(0i64)],
                    data_type: DataType::Int64,
                },
                col("c_v"),
            )],
            None,
        );
        assert!(inner_below_left(&coalesce_on).is_none());

        // 2. Inner ON touches preserved side, but residual filter checks `b_v IS NULL`.
        let is_null_filter = test_join(
            projected_left.clone(),
            c.clone(),
            JoinType::Inner,
            vec![(col("a_i"), col("c_k"))],
            Some(Expr::IsNull(Box::new(col("b_v")))),
        );
        assert!(inner_below_left(&is_null_filter).is_none());

        // 3. Symmetric side with nullable-side key must also be rejected.
        let sym_nullable = test_join(
            c,
            projected_left,
            JoinType::Inner,
            vec![(col("c_v"), col("b_v"))],
            None,
        );
        assert!(inner_below_left(&sym_nullable).is_none());
    }

    #[test]
    fn inner_below_left_handles_nested_left_joins_with_projects() {
        let x = test_scan("x", &["x_k", "x_y", "x_c"]);
        let y = test_scan("y", &["y_k", "y_v"]);
        let b = test_scan("b", &["b_k"]);
        let c = test_scan("c", &["c_k"]);

        // Inner Left wrapped in a subset/reorder Project.
        let xy = test_join(x, y, JoinType::Left, vec![(col("x_y"), col("y_k"))], None);
        let xy_schema = xy.schema();
        let proj_xy = LogicalPlan::Project {
            input: Box::new(xy),
            exprs: vec![
                goose_ir::col_ref(&xy_schema.fields[0]),
                goose_ir::col_ref(&xy_schema.fields[2]),
                goose_ir::col_ref(&xy_schema.fields[4]),
            ],
            schema: Schema::new(vec![
                xy_schema.fields[0].clone(),
                xy_schema.fields[2].clone(),
                xy_schema.fields[4].clone(),
            ]),
        };
        // Outer Left wrapped in a reorder Project.
        let xyb = test_join(
            proj_xy,
            b,
            JoinType::Left,
            vec![(col("x_k"), col("b_k"))],
            None,
        );
        let xyb_schema = xyb.schema();
        let proj_xyb = LogicalPlan::Project {
            input: Box::new(xyb),
            exprs: xyb_schema.fields.iter().map(goose_ir::col_ref).collect(),
            schema: xyb_schema,
        };

        // Case A: `c` references `x_c` (preserved through both Left joins) -> pushes past outer
        // Left, then past inner Left too.
        let plan_x = test_join(
            proj_xyb.clone(),
            c.clone(),
            JoinType::Inner,
            vec![(col("x_c"), col("c_k"))],
            None,
        );
        let step1 = rewrite(plan_x);
        assert!(step1.transformed);
        let LogicalPlan::Project { input: outer_l, .. } = &step1.data else {
            panic!("expected outer Project");
        };
        let LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            left: inner_join,
            ..
        } = outer_l.as_ref()
        else {
            panic!("expected outer Left");
        };
        let step2 = rewrite((**inner_join).clone());
        assert!(
            step2.transformed,
            "c referencing x_c should push past the nested inner Left too"
        );

        // Case B: `c` references `y_v` (preserved by outer Left, nullable in inner Left) ->
        // pushes past outer Left, MUST NOT push past inner Left.
        let plan_y = test_join(
            proj_xyb,
            c,
            JoinType::Inner,
            vec![(col("y_v"), col("c_k"))],
            None,
        );
        let step1_y = rewrite(plan_y);
        assert!(step1_y.transformed);
        let LogicalPlan::Project { input: outer_l, .. } = &step1_y.data else {
            panic!("expected outer Project");
        };
        let LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            left: inner_join_y,
            ..
        } = outer_l.as_ref()
        else {
            panic!("expected outer Left");
        };
        assert!(
            inner_below_left(inner_join_y).is_none(),
            "c referencing y_v must not push past the inner Left where y is nullable"
        );
    }

    #[test]
    fn searched_case_rejects_null_extension_only_when_every_arm_is_null_under_side() {
        let right = Schema::new(vec![
            Field::new("r_val", DataType::Float64, true),
            Field::new("r_flag", DataType::Boolean, true),
        ]);
        let right = |e: &Expr| slot(e, &right).is_some();
        let null_f64 = Expr::Literal(goose_ir::ScalarValue::Null(DataType::Float64));

        // Correlated scalar-subquery pattern (e.g. TPC-DS Q01/Q06/Q30/Q32/Q81/Q92, TPC-H Q20):
        // l_val > CASE WHEN true THEN CASE WHEN (r_flag IS NULL) THEN NULL ELSE r_val END ELSE NULL
        // END
        let inner_case = Expr::Case {
            operand: None,
            when_then: vec![(Expr::IsNull(Box::new(col("r_flag"))), null_f64.clone())],
            else_expr: Some(Box::new(col("r_val"))),
            data_type: DataType::Float64,
        };
        let outer_case = Expr::Case {
            operand: None,
            when_then: vec![(lit(true), inner_case)],
            else_expr: Some(Box::new(null_f64.clone())),
            data_type: DataType::Float64,
        };
        let cmp = Expr::BinaryExpr {
            left: Box::new(col("l_val")),
            op: BinaryOp::Gt,
            right: Box::new(outer_case),
            data_type: DataType::Boolean,
        };
        assert!(rejects(&cmp, &right));

        // COUNT(*) decorrelation pattern (THEN 0 ELSE r_val) is NOT null-rejecting.
        let count_case = Expr::Case {
            operand: None,
            when_then: vec![(Expr::IsNull(Box::new(col("r_flag"))), lit(0.0_f64))],
            else_expr: Some(Box::new(col("r_val"))),
            data_type: DataType::Float64,
        };
        let count_cmp = Expr::BinaryExpr {
            left: Box::new(col("l_val")),
            op: BinaryOp::Gt,
            right: Box::new(count_case),
            data_type: DataType::Boolean,
        };
        assert!(!rejects(&count_cmp, &right));

        // CASE with only literal NULL arms (no reference to `right`) is not strict in `right`.
        let const_null_case = Expr::Case {
            operand: None,
            when_then: vec![(lit(true), null_f64.clone())],
            else_expr: Some(Box::new(null_f64)),
            data_type: DataType::Float64,
        };
        assert!(!strict(&const_null_case, &right));

        // CASE whose ELSE returns a non-strict left column must not reject right null-extension.
        let left_fallback_case = Expr::Case {
            operand: None,
            when_then: vec![(lit(true), col("r_val"))],
            else_expr: Some(Box::new(col("l_fallback"))),
            data_type: DataType::Float64,
        };
        assert!(!strict(&left_fallback_case, &right));
    }

    #[test]
    fn three_valued_rejection_distinguishes_false_from_unknown() {
        let side = |e: &Expr| *e == col("x");
        let not = |e| goose_ir::unary(UnaryOp::Not, e);
        let cmp = col("x").eq(lit(1i64));
        let is_null = Expr::IsNull(Box::new(col("x")));
        let present = Expr::IsNotNull(Box::new(col("x")));
        let other = col("y").eq(lit(1i64));
        for e in [
            present.clone(),
            not(is_null.clone()),
            not(cmp.clone()),
            cmp.clone().and(other.clone()),
            cmp.clone().or(present.clone()),
            goose_ir::try_cast(col("x"), DataType::Int32).eq(lit(1i32)),
        ] {
            assert!(rejects(&e, &side), "{e}");
        }
        for e in [
            is_null,
            not(present),
            cmp.clone().or(other),
            goose_ir::binary(col("x"), BinaryOp::IsDistinctFrom, lit(1i64)),
            goose_ir::binary(
                col("x"),
                BinaryOp::IsNotDistinctFrom,
                lit(ScalarValue::Null(DataType::Int64)),
            ),
        ] {
            assert!(!rejects(&e, &side), "{e}");
        }
        let between = |expr, low| Expr::Between {
            expr: Box::new(expr),
            low: Box::new(low),
            high: Box::new(lit(3i64)),
            negated: false,
        };
        assert!(strict(&between(col("x"), lit(1i64)), &side));
        assert!(!rejects(&not(between(lit(5i64), col("x"))), &side));
        for negated in [true, false] {
            assert!(!strict(
                &Expr::InList {
                    expr: Box::new(col("x")),
                    list: vec![],
                    negated
                },
                &side
            ));
        }
        let case = |fallback| Expr::Case {
            operand: None,
            when_then: vec![(cmp.clone(), lit(true)), (col("y"), lit(false))],
            else_expr: fallback,
            data_type: DataType::Boolean,
        };
        assert!(rejects(&case(None), &side));
        assert!(rejects(&case(Some(Box::new(lit(false)))), &side));
        assert!(!rejects(&case(Some(Box::new(lit(true)))), &side));
    }

    #[test]
    fn only_strict_string_calls_and_null_fallbacks_propagate_null() {
        let side = |e: &Expr| *e == col("x");
        let call = |func, fallback| Expr::ScalarFunction {
            func,
            args: vec![col("x"), fallback],
            data_type: DataType::Utf8,
        };
        let text = lit(ScalarValue::Utf8("fallback".into()));
        assert!(strict(&call(ScalarFunc::ConcatStrict, text.clone()), &side));
        assert!(!strict(&call(ScalarFunc::Concat, text.clone()), &side));
        assert!(!strict(&call(ScalarFunc::Coalesce, text), &side));
        assert!(strict(
            &call(ScalarFunc::Coalesce, lit(ScalarValue::Null(DataType::Utf8))),
            &side
        ));
        assert!(strict(&call(ScalarFunc::Coalesce, col("x")), &side));
    }

    #[test]
    fn shared_display_names_bind_by_id_through_alias_and_residual() {
        let scan = |name: &str, id| {
            LogicalPlan::TableScan(goose_ir::TableScanSpec::new(
                name,
                Schema::new(vec![
                    Field::new("id", DataType::Int64, false).with_id(goose_ir::ColumnId(id)),
                ]),
            ))
        };
        let a = scan("a", 1);
        let b = scan("b", 2);
        let c = scan("c", 3);
        let key = |p: &LogicalPlan| goose_ir::col_ref(p.schema().field(0));
        let (ak, bk, ck) = (key(&a), key(&b), key(&c));
        let ab = test_join(a, b, JoinType::Left, vec![(ak.clone(), bk.clone())], None);
        let filtered = |e| {
            rewrite(LogicalPlan::Filter {
                input: Box::new(ab.clone()),
                predicate: Expr::IsNotNull(Box::new(e)),
            })
        };
        assert!(!filtered(col("id")).transformed);
        assert!(!filtered(ak.clone()).transformed);
        assert!(filtered(bk.clone()).transformed);
        let renamed = Schema::new(vec![
            Field::new("payload", DataType::Int64, true).with_qualifier("q"),
            Field::new("key", DataType::Int64, false).with_qualifier("q"),
        ]);
        let projected = LogicalPlan::Project {
            input: Box::new(ab),
            exprs: vec![bk.clone().alias("payload"), ak.clone().alias("key")],
            schema: renamed,
        };
        let inner = |filter| {
            test_join(
                projected.clone(),
                c.clone(),
                JoinType::Inner,
                vec![(goose_ir::qualified_col("q", "key"), ck.clone())],
                filter,
            )
        };
        let moved = rewrite(inner(None)).data;
        let LogicalPlan::Project { exprs, .. } = &moved else {
            panic!()
        };
        assert_eq!(*exprs, vec![bk, ak, ck.clone()]);
        let result = rewrite(inner(Some(
            goose_ir::qualified_col("q", "payload").eq(ck.clone()),
        )));
        assert!(result.transformed);
        let LogicalPlan::Join { left, .. } = &result.data else {
            panic!()
        };
        assert!(matches!(
            projected_join(left),
            Some((
                LogicalPlan::Join {
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                    ..
                },
                _
            ))
        ));
    }
}
