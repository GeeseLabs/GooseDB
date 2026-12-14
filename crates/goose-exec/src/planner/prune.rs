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

//! Column demand and output layout after physical join selection.

use super::*;

/// Substitute an output column only when its binding picks one projection slot.
pub(super) fn inline_projection(expr: Expr, schema: &Schema, columns: &[Expr]) -> Option<Expr> {
    goose_ir::transform_expr_up_opt(expr, &mut |node| {
        if matches!(node, Expr::Column { .. }) {
            let slot = goose_ir::properties::column_slot(&node, schema)?;
            let replacement = match columns.get(slot)? {
                Expr::Alias { expr, .. } => expr.as_ref(),
                expr => expr,
            };
            Some(goose_ir::Transformed::yes(replacement.clone()))
        } else {
            Some(goose_ir::Transformed::no(node))
        }
    })
    .map(|result| result.data)
}

/// Join reordering can insert a projection that only swaps column positions.
/// Compose references through it after pruning, retaining the outer names and IDs.
fn merge_column_project(input: &mut Box<PhysicalPlan>, exprs: &mut Vec<Expr>) {
    let PhysicalPlan::Project {
        input: child,
        exprs: columns,
        schema,
    } = input.as_mut()
    else {
        return;
    };
    if !columns.iter().all(|c| matches!(c, Expr::Column { .. }))
        || exprs.iter().any(Expr::contains_subquery)
    {
        return;
    }
    let merged: Option<Vec<_>> = exprs
        .iter()
        .map(|expr| inline_projection(expr.clone(), schema, columns))
        .collect();
    if let Some(merged) = merged {
        *exprs = merged;
        **input = child.take();
    }
}

fn qualifier_compatible(
    src: &goose_ir::Field,
    dst: &goose_ir::Field,
    output: &Schema,
    idx: usize,
) -> bool {
    if dst.qualifier == src.qualifier {
        return true;
    }
    let (None, Some(q)) = (&dst.qualifier, &src.qualifier) else {
        return false;
    };
    !output.fields.iter().enumerate().any(|(j, other)| {
        j != idx
            && ((other.qualifier.as_deref() == Some(q.as_str()) && other.name == dst.name)
                || other
                    .name
                    .strip_prefix(q.as_str())
                    .and_then(|rest| rest.strip_prefix('.'))
                    == Some(dst.name.as_str()))
    })
}

/// Use the child's actual layout after pruning. Only a scan can change
/// its output order here. A residual filter still needs its input columns.
fn absorb_project(input: &mut PhysicalPlan, exprs: &[Expr], output: &Schema) -> bool {
    let source = input.schema_ref();
    if exprs.len() != output.len() || output.len() > source.len() {
        return false;
    }
    let mut slots = Vec::new();
    for (out_idx, (expr, field)) in exprs.iter().zip(&output.fields).enumerate() {
        let Some(i) = goose_ir::properties::direct_slot(expr, &source) else {
            return false;
        };
        let src = source.field(i);
        if src != field || !qualifier_compatible(src, field, output, out_idx) || slots.contains(&i)
        {
            return false;
        }
        slots.push(i);
    }
    let same_width = slots.len() == source.len();
    if same_width && slots.iter().copied().eq(0..source.len()) {
        return true;
    }
    let PhysicalPlan::Scan { spec } = input else {
        return false;
    };
    if !same_width && !spec.filters.is_empty() {
        return false;
    }
    if let Some(projection) = &spec.projection {
        for slot in &mut slots {
            *slot = projection[*slot];
        }
    }
    spec.projection = Some(slots);
    true
}

fn prune_with<'a>(
    input: &mut PhysicalPlan,
    mut required: HashSet<ColumnKey>,
    expressions: impl IntoIterator<Item = &'a Expr>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) {
    let schema = input.schema();
    for expr in expressions {
        expr.referenced_keys_in(&schema, &mut required);
    }
    prune_join_outputs(input, &required, catalog);
}

pub(crate) fn prune_join_outputs(
    plan: &mut PhysicalPlan,
    required: &HashSet<ColumnKey>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) {
    let prune_all = |input: &mut PhysicalPlan| {
        prune_join_outputs(input, &all_field_keys(&input.schema_ref()), catalog);
    };
    match plan {
        PhysicalPlan::Scan { spec } => {
            if catalog
                .get(&spec.table_name)
                .is_some_and(|ts| ts.supports_unprojected_filters())
            {
                if let Some(indices) = &mut spec.projection {
                    indices.retain(|&i| {
                        spec.schema
                            .fields
                            .get(i)
                            .is_some_and(|f| required.contains(&f.key()))
                    });
                } else {
                    let indices = spec.schema.required_indices(required);
                    if indices.len() < spec.schema.len() {
                        spec.projection = Some(indices);
                    }
                }
            }
        }
        PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. }
        | PhysicalPlan::CteRef { .. } => {}
        PhysicalPlan::OrderedProducer { input } => prune_join_outputs(input, required, catalog),
        PhysicalPlan::Filter { input, predicate } => {
            prune_with(input, required.clone(), [&*predicate], catalog);
        }
        PhysicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let in_schema = input.schema();
            let mut child_req = HashSet::new();
            let mut fields = std::mem::take(&mut schema.fields).into_iter();
            exprs.retain(|expr| {
                let field = fields.next().expect("project field per expression");
                if required.contains(&field.key())
                    || !goose_function::expr_is_infallible(expr, Some(&in_schema))
                {
                    expr.referenced_keys_in(&in_schema, &mut child_req);
                    schema.fields.push(field);
                    true
                } else {
                    false
                }
            });
            prune_join_outputs(input, &child_req, catalog);
            merge_column_project(input, exprs);
            if absorb_project(input, exprs, schema) {
                *plan = input.take();
            }
        }
        PhysicalPlan::HashAgg {
            input,
            mode:
                HashAggMode::Final
                | HashAggMode::Rollup
                | HashAggMode::RollupPartial(_)
                | HashAggMode::RollupPrunedPartial(_),
            ..
        } => {
            // Final-stage state columns are consumed by position.
            prune_all(input);
        }
        PhysicalPlan::HashAgg {
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => {
            prune_with(
                input,
                HashSet::new(),
                group_exprs.iter().chain(aggr_exprs.iter()),
                catalog,
            );
            // Raw aggregation binds columns by identity. A reorder between the join and
            // aggregate otherwise hides runtime-verified build keys from grouping.
            if let PhysicalPlan::Project {
                input: join,
                exprs,
                schema,
            } = input.as_mut()
            {
                let source = join.schema();
                let slot = goose_ir::properties::column_slot;
                if matches!(join.as_ref(), PhysicalPlan::HashJoin { .. })
                    && exprs.iter().all(|e| slot(e, &source).is_some())
                    && group_exprs.iter().chain(aggr_exprs.iter()).all(|expr| {
                        !expr.any_expr(&mut |e| {
                            matches!(e, Expr::Column { .. })
                                && !slot(e, schema)
                                    .is_some_and(|i| slot(&exprs[i], &source) == slot(e, &source))
                        })
                    })
                {
                    **input = join.take();
                }
            }
        }
        PhysicalPlan::Unnest {
            input,
            exprs,
            outer_on,
            ..
        } => {
            prune_with(
                input,
                required.clone(),
                exprs.iter().chain(outer_on.iter()),
                catalog,
            );
        }
        PhysicalPlan::Expand {
            input, projections, ..
        } => {
            prune_with(input, HashSet::new(), projections.iter().flatten(), catalog);
        }
        PhysicalPlan::Window {
            input,
            window_exprs,
            schema,
            ..
        } => {
            let fields = schema
                .fields
                .split_off(schema.fields.len() - window_exprs.len());
            prune_with(
                input,
                required.clone(),
                window_exprs.iter().flat_map(|w| w.expressions()),
                catalog,
            );
            *schema = input.schema();
            schema.fields.extend(fields);
        }
        PhysicalPlan::Sort { input, exprs } | PhysicalPlan::TopN { input, exprs, .. } => {
            prune_with(
                input,
                required.clone(),
                exprs.iter().map(|s| &s.expr),
                catalog,
            );
        }
        PhysicalPlan::Limit { input, .. } => prune_join_outputs(input, required, catalog),
        PhysicalPlan::WithCtes { ctes, body } => {
            for cte in ctes {
                prune_all(&mut cte.plan);
            }
            prune_join_outputs(body, required, catalog);
        }
        PhysicalPlan::Distinct { input, .. } | PhysicalPlan::Sink { input, .. } => {
            prune_all(input);
        }
        PhysicalPlan::Exchange {
            input,
            partitioning,
        } => match partitioning {
            Partitioning::Hash(keys, _) => {
                prune_with(input, required.clone(), keys.iter(), catalog)
            }
            _ => prune_join_outputs(input, required, catalog),
        },
        PhysicalPlan::SetOperation { inputs, .. } | PhysicalPlan::Union { inputs, .. } => {
            // Union combines branches positionally: keep each branch's full schema intact
            for inp in inputs {
                prune_all(inp);
            }
        }
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            on,
            filter,
            schema,
            output_projection,
            ..
        } => prune_join_node_outputs(
            left,
            right,
            *join_type,
            on,
            filter.as_ref(),
            None,
            schema,
            output_projection,
            required,
            catalog,
        ),
        PhysicalPlan::AsofJoin {
            left,
            right,
            join_type,
            on,
            left_time,
            right_time,
            schema,
            output_projection,
            ..
        } => prune_join_node_outputs(
            left,
            right,
            JoinType::from(*join_type),
            on,
            None,
            Some((left_time, right_time)),
            schema,
            output_projection,
            required,
            catalog,
        ),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Mutates a join node’s output schema and projection in place"
)]
fn prune_join_node_outputs(
    left: &mut PhysicalPlan,
    right: &mut PhysicalPlan,
    join_type: JoinType,
    on: &[(Expr, Expr)],
    filter: Option<&Expr>,
    times: Option<(&Expr, &Expr)>,
    schema: &mut Schema,
    output_projection: &mut Option<(Vec<usize>, Vec<usize>)>,
    required: &HashSet<ColumnKey>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) {
    if join_type.appends_subquery_value() {
        let left_req = all_field_keys(&left.schema_ref());
        let right_req = all_field_keys(&right.schema_ref());
        prune_join_outputs(left, &left_req, catalog);
        prune_join_outputs(right, &right_req, catalog);
        return;
    }
    let (left_req, right_req) = join_type.input_columns(
        (&left.schema_ref(), &right.schema_ref()),
        on,
        filter,
        times,
        required,
    );
    prune_join_outputs(left, &left_req, catalog);
    prune_join_outputs(right, &right_req, catalog);

    let ls = left.schema();
    let rs = right.schema();
    if join_type == JoinType::RightSemi {
        // Output slots always name build columns, so lineage never resolves them to the probe.
        let mut r_idxs = rs.required_indices(required);
        if r_idxs.is_empty() && !rs.fields.is_empty() {
            r_idxs.push(0);
        }
        *schema = Schema::new(r_idxs.iter().map(|&i| rs.field(i).clone()).collect());
        *output_projection = Some((Vec::new(), r_idxs));
        return;
    }
    let mut l_idxs = ls.required_indices(required);
    let r_idxs = if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
        Vec::new()
    } else {
        rs.required_indices(required)
    };
    // Guard against 0-column output (e.g. COUNT(*) directly over HashJoin)
    if l_idxs.is_empty() && r_idxs.is_empty() && !ls.fields.is_empty() {
        l_idxs.push(0);
    }

    let fields = join_type.output_columns(
        l_idxs.iter().map(|&i| ls.field(i).clone()).collect(),
        r_idxs.iter().map(|&i| rs.field(i).clone()),
        |f| f.nullable = true,
    );
    *schema = Schema::new(fields);

    let keeps_all_left = l_idxs.len() == ls.len();
    let keeps_all_right =
        matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) || r_idxs.len() == rs.len();
    *output_projection = if keeps_all_left && keeps_all_right {
        None
    } else {
        Some((l_idxs, r_idxs))
    };
}

#[cfg(test)]
mod tests {
    use goose_dataframe::SessionContext;

    use super::*;

    #[test]
    fn scan_composes_existing_projection_in_output_order() {
        let schema = Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
            Field::new("z", DataType::Int64, true),
        ]);
        let mut spec = TableScanSpec::new("t", schema.clone());
        spec.projection = Some(vec![0, 2]);
        let mut input = PhysicalPlan::Scan { spec };
        let output = schema.project(&[2, 0]).unwrap();
        assert!(absorb_project(
            &mut input,
            &[col("z"), col("x").alias("x")],
            &output
        ));
        assert_eq!(input.schema(), output);
    }

    fn scan_join(predicate: &str) -> (String, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("items.csv");
        std::fs::write(&path, "id,v,x,y\n1,10,2,3\n1,20,4,2\n2,30,3,2\n").unwrap();
        let scan = format!("read_csv('{}')", path.display());
        let ctx = SessionContext::new();
        let run = |prefix: &str, source: &str| {
            let sql = format!(
                "{prefix} SELECT a.v, b.v FROM {source} a JOIN {source} b ON a.id = b.id
                 WHERE {predicate} ORDER BY a.v, b.v"
            );
            let logical = ctx.query_logical_plan(&sql).unwrap();
            let plan = ctx.physical_query_plan(&logical).unwrap();
            let (batches, _) = ctx.execute_physical(&plan).unwrap();
            let mut rows = Vec::new();
            for batch in batches {
                let batch = batch.compact();
                rows.extend((0..batch.num_rows).map(|i| batch.get_row(i)));
            }
            (plan.display_tree(), rows)
        };
        let (direct, expected) = run("", &scan);
        let (inlined, rows) = run(&format!("WITH src AS (SELECT * FROM {scan})"), "src");
        assert!(!expected.is_empty());
        assert_eq!(rows, expected);
        (inlined, direct)
    }

    #[test]
    fn repeated_scan_cte_matches_direct_scans() {
        for predicate in ["b.v > 12", "b.v > a.v"] {
            let (inlined, direct) = scan_join(predicate);
            assert!(!inlined.contains("ProjectExec"), "{inlined}");
            assert_eq!(inlined, direct);
        }
    }

    #[test]
    fn residual_filter_keeps_predicate_columns_until_projection() {
        let (plan, _) = scan_join("b.x > b.y");
        let nodes: Vec<_> = plan.lines().map(str::trim).collect();
        assert!(
            nodes
                .windows(2)
                .any(|pair| pair == ["ProjectExec: [id, v]", "FilterExec: (x > y)"]),
            "{plan}"
        );
    }
}
