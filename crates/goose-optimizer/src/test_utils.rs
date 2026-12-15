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

pub(crate) fn scan(table: &str, names: &[&str]) -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new(
        table,
        Schema::new(
            names
                .iter()
                .map(|n| Field::new(*n, DataType::Int64, true))
                .collect(),
        ),
    ))
}
pub(crate) fn project(input: LogicalPlan, exprs: Vec<Expr>) -> LogicalPlan {
    let schema = Schema::new(
        exprs
            .iter()
            .map(|e| e.to_field(&input.schema()).unwrap())
            .collect(),
    );
    LogicalPlan::Project {
        input: Box::new(input),
        exprs,
        schema,
    }
}
pub(crate) fn filter(input: LogicalPlan, predicate: Expr) -> LogicalPlan {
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
    let schema = if matches!(ty, JoinType::LeftSemi | JoinType::LeftAnti) {
        l.schema()
    } else {
        l.schema().merge(&r.schema())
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
