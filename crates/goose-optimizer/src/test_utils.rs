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

use goose_ir::*;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_types::next_column_id;

#[derive(Default)]
pub(crate) struct MockStats {
    pub rows: Vec<(&'static str, u64)>,
    pub ndvs: Vec<(&'static str, &'static str, u64)>,
    pub column: Option<(&'static str, &'static str, stats::ColumnStatistics)>,
}

impl MockStats {
    pub fn rows(rows: impl Into<Vec<(&'static str, u64)>>) -> Self {
        Self {
            rows: rows.into(),
            ..Self::default()
        }
    }

    pub fn with_ndvs(mut self, ndvs: impl Into<Vec<(&'static str, &'static str, u64)>>) -> Self {
        self.ndvs = ndvs.into();
        self
    }
}

impl StatisticsProvider for MockStats {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        let (_, rows) = self.rows.iter().find(|(name, _)| *name == table)?;
        Some(TableStatistics {
            num_rows: Some(goose_ir::stats::Estimate::Exact {
                value: *rows,
                source: goose_ir::stats::Provenance::Catalog,
            }),
            ..TableStatistics::default()
        })
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<stats::ColumnStatistics> {
        let (t, c, stats) = self.column.as_ref()?;
        (*t == table && *c == column).then(|| stats.clone())
    }

    fn column_distinct_count(&self, table: &str, column: &str) -> Option<u64> {
        self.ndvs
            .iter()
            .find(|(t, c, _)| *t == table && *c == column)
            .map(|(_, _, ndv)| *ndv)
    }
}

fn bind_expr(expr: Expr, schema: &Schema) -> Expr {
    transform_expr_up_infallible(expr, &mut |e| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = &e
            && !id.is_bound()
            && let Some(idx) = schema.resolve_column(*id, qualifier.as_deref(), name)
            && schema.field(idx).column_id().is_bound()
        {
            return Transformed::yes(col_ref(schema.field(idx)));
        }
        Transformed::no(e)
    })
    .data
}

pub(crate) fn scan(table: &str, names: &[&str]) -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new(
        table,
        Schema::new(
            names
                .iter()
                .map(|n| Field::new(*n, DataType::Int64, true).with_id(next_column_id()))
                .collect(),
        ),
    ))
}
pub(crate) fn project(input: LogicalPlan, exprs: Vec<Expr>) -> LogicalPlan {
    let in_schema = input.schema();
    let exprs: Vec<Expr> = exprs
        .into_iter()
        .map(|e| bind_expr(e, &in_schema))
        .collect();
    let schema = Schema::new(
        exprs
            .iter()
            .map(|e| {
                let mut f = e.to_field(&in_schema).unwrap();
                if f.id.is_none() || matches!(e, Expr::Alias { .. }) {
                    f = f.with_id(next_column_id());
                }
                f
            })
            .collect(),
    );
    LogicalPlan::Project {
        input: Box::new(input),
        exprs,
        schema,
    }
}
pub(crate) fn filter(input: LogicalPlan, predicate: Expr) -> LogicalPlan {
    let predicate = bind_expr(predicate, &input.schema());
    LogicalPlan::Filter {
        input: Box::new(input),
        predicate,
    }
}
pub(crate) fn join(
    l: LogicalPlan,
    r: LogicalPlan,
    ty: JoinType,
    on: Vec<(Expr, Expr)>,
    filter: Option<Expr>,
) -> LogicalPlan {
    let ls = l.schema();
    let rs = r.schema();
    let combined = ls.merge(&rs);
    let on = on
        .into_iter()
        .map(|(le, re)| (bind_expr(le, &ls), bind_expr(re, &rs)))
        .collect();
    let filter = filter.map(|f| bind_expr(f, &combined));
    let schema = if matches!(ty, JoinType::LeftSemi | JoinType::LeftAnti) {
        ls
    } else {
        combined
    };
    LogicalPlan::Join {
        left: Box::new(l),
        right: Box::new(r),
        schema,
        join_type: ty,
        on,
        filter,
    }
}
pub(crate) fn count_nodes(p: &LogicalPlan, test: fn(&LogicalPlan) -> bool) -> usize {
    usize::from(test(p))
        + p.children()
            .into_iter()
            .map(|c| count_nodes(c, test))
            .sum::<usize>()
}
pub(crate) fn inner_join(
    left: LogicalPlan,
    right: LogicalPlan,
    on: Vec<(Expr, Expr)>,
) -> LogicalPlan {
    join(left, right, JoinType::Inner, on, None)
}

pub(crate) fn bound_field(name: &str, ty: DataType) -> Field {
    Field::new(name, ty, false).with_id(next_column_id())
}

pub(crate) fn bound_scan(name: &str, fields: &[&Field], filters: Vec<Expr>) -> LogicalPlan {
    let schema = Schema::new(fields.iter().map(|field| (*field).clone()).collect());
    let mut spec = TableScanSpec::new(name, schema);
    spec.filters = filters;
    LogicalPlan::TableScan(spec)
}
