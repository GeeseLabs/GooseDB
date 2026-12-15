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

//! Test-only helper for assigning `ColumnId`s and binding `Expr::Column` / `Expr::OuterColumn`
//! references in hand-constructed `LogicalPlan` trees.

use std::collections::HashSet;

use goose_types::ColumnId;
use goose_types::Field;
use goose_types::Schema;
use goose_types::next_column_id;

use crate::Expr;
use crate::JoinType;
use crate::LogicalPlan;
use crate::SortExpr;
use crate::Transformed;
use crate::WindowExpr;
use crate::col_ref;
use crate::transform_expr_up_infallible;

fn ensure_field_id(field: &mut Field) {
    if field.id.is_none_or(|id| !id.is_bound()) {
        field.id = Some(next_column_id());
    }
}

fn ensure_schema_ids(schema: &mut Schema) {
    for field in &mut schema.fields {
        ensure_field_id(field);
    }
}

/// Stamps missing `ColumnId`s onto hand-built `LogicalPlan` schemas and resolves unbound
/// `Expr::Column` / `Expr::OuterColumn` references bottom-up. Already-bound `ColumnId`s are
/// preserved verbatim.
pub fn bind_test_plan(mut plan: LogicalPlan) -> LogicalPlan {
    let mut outer = Vec::new();
    bind_plan_in_place(&mut plan, &mut outer);
    plan
}

fn bind_expr(expr: Expr, schema: &Schema, outer: &mut Vec<Schema>) -> Expr {
    transform_expr_up_infallible(expr, &mut |mut e| {
        match &mut e {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } if !id.is_bound() => {
                if let Some(idx) = schema.resolve_column(*id, qualifier.as_deref(), name) {
                    return Transformed::yes(col_ref(schema.field(idx)));
                }
            }
            Expr::OuterColumn {
                id,
                qualifier,
                name,
                data_type,
                nullable,
                depth,
            } if !id.is_bound() => {
                let resolved = depth
                    .checked_sub(1)
                    .and_then(|back| outer.len().checked_sub(1 + back))
                    .and_then(|idx| {
                        let outer_schema = &outer[idx];
                        outer_schema
                            .resolve_column(*id, qualifier.as_deref(), name)
                            .map(|col_idx| outer_schema.field(col_idx))
                    });
                if let Some(field) = resolved {
                    *id = field.column_id();
                    if qualifier.is_none() {
                        *qualifier = field.qualifier.clone();
                    }
                    *name = field.name.clone();
                    *data_type = field.data_type.clone();
                    *nullable = field.nullable;
                    return Transformed::yes(e);
                }
            }
            Expr::ScalarSubquery(sub)
            | Expr::Exists { subquery: sub, .. }
            | Expr::InSubquery { subquery: sub, .. } => {
                outer.push(schema.clone());
                bind_plan_in_place(sub, outer);
                outer.pop();
                return Transformed::yes(e);
            }
            _ => {}
        }
        Transformed::no(e)
    })
    .data
}

fn bind_exprs(exprs: &mut [Expr], schema: &Schema, outer: &mut Vec<Schema>) {
    for expr in exprs {
        let taken = std::mem::replace(expr, crate::lit(false));
        *expr = bind_expr(taken, schema, outer);
    }
}

fn bind_sorts(exprs: &mut [SortExpr], schema: &Schema, outer: &mut Vec<Schema>) {
    for sort in exprs {
        let taken = std::mem::replace(&mut sort.expr, crate::lit(false));
        sort.expr = bind_expr(taken, schema, outer);
    }
}

fn bind_window(window: &mut WindowExpr, schema: &Schema, outer: &mut Vec<Schema>) {
    bind_exprs(&mut window.args, schema, outer);
    bind_exprs(&mut window.partition_by, schema, outer);
    bind_sorts(&mut window.order_by, schema, outer);
    if let Some(filter) = &mut window.filter {
        let taken = std::mem::replace(filter.as_mut(), crate::lit(false));
        **filter = bind_expr(taken, schema, outer);
    }
}

fn copy_or_stamp_ids(schema: &mut Schema, source_fields: &[Field]) {
    for (i, field) in schema.fields.iter_mut().enumerate() {
        if field.id.is_none_or(|id| !id.is_bound()) {
            if let Some(src) = source_fields.get(i)
                && let Some(id) = src.id.filter(|id| id.is_bound())
            {
                field.id = Some(id);
            } else {
                field.id = Some(next_column_id());
            }
        }
    }
}

#[stacksafe::stacksafe]
fn bind_plan_in_place(plan: &mut LogicalPlan, outer: &mut Vec<Schema>) {
    match plan {
        LogicalPlan::TableScan(spec) => {
            ensure_schema_ids(&mut spec.schema);
            let schema = spec.schema.clone();
            bind_exprs(&mut spec.filters, &schema, outer);
        }
        LogicalPlan::Values { schema, .. }
        | LogicalPlan::EmptyRelation { schema, .. }
        | LogicalPlan::CteRef { schema, .. } => {
            ensure_schema_ids(schema);
        }
        LogicalPlan::WithCtes { ctes, body } => {
            for cte in ctes {
                bind_plan_in_place(&mut cte.plan, outer);
            }
            bind_plan_in_place(body, outer);
        }
        LogicalPlan::Filter { input, predicate } => {
            bind_plan_in_place(input, outer);
            let in_schema = input.schema();
            let taken = std::mem::replace(predicate, crate::lit(false));
            *predicate = bind_expr(taken, &in_schema, outer);
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            bind_plan_in_place(input, outer);
            let in_schema = input.schema();
            bind_exprs(exprs, &in_schema, outer);
            let mut used: HashSet<ColumnId> = schema
                .fields
                .iter()
                .filter_map(|f| f.id.filter(|id| id.is_bound()))
                .collect();
            for (expr, field) in exprs.iter().zip(&mut schema.fields) {
                if field.id.is_none_or(|id| !id.is_bound()) {
                    if let Expr::Column { id, .. } = expr
                        && id.is_bound()
                        && used.insert(*id)
                    {
                        field.id = Some(*id);
                    } else {
                        let fresh = next_column_id();
                        used.insert(fresh);
                        field.id = Some(fresh);
                    }
                }
            }
            ensure_schema_ids(schema);
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            schema,
            ..
        } => {
            bind_plan_in_place(input, outer);
            let in_schema = input.schema();
            bind_exprs(group_exprs, &in_schema, outer);
            bind_exprs(aggr_exprs, &in_schema, outer);
            let mut used: HashSet<ColumnId> = schema
                .fields
                .iter()
                .filter_map(|f| f.id.filter(|id| id.is_bound()))
                .collect();
            for (i, field) in schema.fields.iter_mut().enumerate() {
                if field.id.is_none_or(|id| !id.is_bound()) {
                    if i < group_exprs.len()
                        && let Expr::Column { id, .. } = &group_exprs[i]
                        && id.is_bound()
                        && used.insert(*id)
                    {
                        field.id = Some(*id);
                    } else {
                        let fresh = next_column_id();
                        used.insert(fresh);
                        field.id = Some(fresh);
                    }
                }
            }
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            filter,
            schema,
        } => {
            bind_plan_in_place(left, outer);
            let ls = left.schema();
            outer.push(ls.clone());
            bind_plan_in_place(right, outer);
            outer.pop();
            let rs = right.schema();
            let combined = ls.merge(&rs);
            for (l, r) in on {
                let lt = std::mem::replace(l, crate::lit(false));
                let lt = bind_expr(lt, &ls, outer);
                *l = bind_expr(lt, &combined, outer);
                let rt = std::mem::replace(r, crate::lit(false));
                let rt = bind_expr(rt, &rs, outer);
                *r = bind_expr(rt, &combined, outer);
            }
            if let Some(f) = filter {
                let taken = std::mem::replace(f, crate::lit(false));
                *f = bind_expr(taken, &combined, outer);
            }
            let source_fields: &[Field] = match join_type {
                JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::LeftMark
                | JoinType::LeftMarkIn => &ls.fields,
                JoinType::RightSemi => &rs.fields,
                _ => &combined.fields,
            };
            copy_or_stamp_ids(schema, source_fields);
        }
        LogicalPlan::AsofJoin {
            left,
            right,
            on,
            left_time,
            right_time,
            schema,
            ..
        } => {
            bind_plan_in_place(left, outer);
            let ls = left.schema();
            outer.push(ls.clone());
            bind_plan_in_place(right, outer);
            outer.pop();
            let rs = right.schema();
            let combined = ls.merge(&rs);
            for (l, r) in on {
                let lt = std::mem::replace(l, crate::lit(false));
                *l = bind_expr(lt, &ls, outer);
                let rt = std::mem::replace(r, crate::lit(false));
                *r = bind_expr(rt, &rs, outer);
            }
            let lt = std::mem::replace(left_time, crate::lit(false));
            *left_time = bind_expr(lt, &ls, outer);
            let rt = std::mem::replace(right_time, crate::lit(false));
            *right_time = bind_expr(rt, &rs, outer);
            copy_or_stamp_ids(schema, &combined.fields);
        }
        LogicalPlan::Sort { input, exprs } | LogicalPlan::TopN { input, exprs, .. } => {
            bind_plan_in_place(input, outer);
            let in_schema = input.schema();
            bind_sorts(exprs, &in_schema, outer);
        }
        LogicalPlan::Limit { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sink { input, .. } => {
            bind_plan_in_place(input, outer);
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            schema,
            ..
        } => {
            bind_plan_in_place(input, outer);
            let in_schema = input.schema();
            for window in window_exprs {
                bind_window(window, &in_schema, outer);
            }
            copy_or_stamp_ids(schema, &in_schema.fields);
        }
        LogicalPlan::Expand {
            input,
            projections,
            schema,
        } => {
            bind_plan_in_place(input, outer);
            let in_schema = input.schema();
            for row in projections {
                bind_exprs(row, &in_schema, outer);
            }
            ensure_schema_ids(schema);
        }
        LogicalPlan::Unnest {
            outer_on,
            input,
            exprs,
            fields,
        } => {
            bind_plan_in_place(input, outer);
            let in_schema = input.schema();
            bind_exprs(exprs, &in_schema, outer);
            for field in fields.iter_mut() {
                ensure_field_id(field);
            }
            if let Some(pred) = outer_on {
                let out_schema = in_schema.merge(&Schema::new(fields.clone()));
                let taken = std::mem::replace(pred, crate::lit(false));
                *pred = bind_expr(taken, &out_schema, outer);
            }
        }
        LogicalPlan::Union { inputs, schema, .. }
        | LogicalPlan::SetOperation { inputs, schema, .. } => {
            for input in inputs.iter_mut() {
                bind_plan_in_place(input, outer);
            }
            let first = inputs.first().map(LogicalPlan::schema);
            copy_or_stamp_ids(schema, first.as_ref().map_or(&[], |s| &s.fields));
        }
    }
}
