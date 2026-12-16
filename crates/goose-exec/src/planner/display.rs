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

//! Physical EXPLAIN output.

use std::fmt::Write as _;

use goose_ir::display::TreePrefix;
use goose_ir::display::cte_label;
use goose_ir::display::with_cte_labels;
use goose_vector::source::PlannedFilePruning;

use super::*;

/// Metadata captured once for the selected physical scans, before execution.
#[derive(Default)]
pub struct ScanPruning<'a> {
    tables: HashMap<&'a str, HashMap<&'a [Expr], Option<PlannedFilePruning>>>,
}

impl ScanPruning<'_> {
    /// Profiles identify a scan by table only. Avoid attaching a different scan's
    /// counts when the same table occurs with several predicates.
    pub(crate) fn for_profile(&self, table: &str) -> Option<PlannedFilePruning> {
        let mut scans = self.tables.get(table)?.values().copied();
        let first = scans.next()??;
        scans.all(|counts| counts == Some(first)).then_some(first)
    }
}

impl PhysicalPlan {
    pub fn scan_pruning(
        &self,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<ScanPruning<'_>, ExecError> {
        let mut scans = Vec::new();
        self.visit(&mut |node| {
            if let Self::Scan { spec } = node {
                scans.push(spec);
            }
        });
        let mut pruning = ScanPruning::default();
        for spec in scans {
            if let Some(source) = catalog.get(&spec.table_name) {
                let table = pruning.tables.entry(&spec.table_name).or_default();
                if let std::collections::hash_map::Entry::Vacant(slot) = table.entry(&spec.filters)
                {
                    slot.insert(
                        source
                            .planned_file_pruning(&spec.filters)
                            .map_err(ExecError::from_io)?,
                    );
                }
            }
        }
        Ok(pruning)
    }

    pub fn display_tree(&self) -> String {
        self.display_tree_with_pruning(&ScanPruning::default())
    }

    pub fn display_tree_with_pruning(&self, pruning: &ScanPruning<'_>) -> String {
        with_cte_labels(|| {
            let mut out = String::new();
            self.fmt_node(TreePrefix::default(), &mut out, pruning);
            out
        })
    }

    fn fmt_node(&self, pad: TreePrefix, out: &mut String, pruning: &ScanPruning<'_>) {
        match self {
            PhysicalPlan::Scan { spec } => {
                let proj = match &spec.projection {
                    Some(idxs) => {
                        let names: Vec<&str> = idxs
                            .iter()
                            .filter_map(|&i| spec.schema.fields.get(i).map(|f| f.name.as_str()))
                            .collect();
                        format!("projection=[{}]", names.join(", "))
                    }
                    None => "projection=[*]".to_string(),
                };
                let _ = write!(out, "{pad}MorselScanExec: {} {proj}", spec.table_name);
                if !spec.filters.is_empty() {
                    let _ = write!(out, ", filters=[{}]", join_display(&spec.filters));
                }
                if !spec.key_sets.is_empty() {
                    let _ = write!(out, ", key_sets={}", spec.key_sets.len());
                }
                if let Some(limit) = spec.limit {
                    let _ = write!(out, ", limit={limit}");
                }
                if let Some(Some(counts)) = pruning
                    .tables
                    .get(spec.table_name.as_str())
                    .and_then(|scans| scans.get(spec.filters.as_slice()))
                {
                    let _ = write!(
                        out,
                        ", planned_pruned_files={}/{}",
                        counts.pruned_files, counts.total_files
                    );
                }
                out.push('\n');
            }
            PhysicalPlan::OrderedProducer { .. } => {
                let _ = writeln!(out, "{pad}OrderedProducerExec");
            }
            PhysicalPlan::Values { rows, .. } => {
                let _ = writeln!(out, "{pad}ValuesExec: {} rows", rows.len());
            }
            PhysicalPlan::EmptyRelation {
                produce_one_row, ..
            } => {
                let _ = writeln!(out, "{pad}EmptyRelationExec: one_row={produce_one_row}");
            }
            PhysicalPlan::Filter { predicate, .. } => {
                let _ = writeln!(out, "{pad}FilterExec: {predicate}");
            }
            PhysicalPlan::Project { exprs, .. } => {
                let _ = writeln!(out, "{pad}ProjectExec: [{}]", join_display(exprs));
            }
            PhysicalPlan::HashAgg {
                group_exprs,
                aggr_exprs,
                mode,
                ..
            } => {
                let label = match mode {
                    HashAggMode::RollupPartial(_) => "RollupPartial",
                    HashAggMode::RollupPrunedPartial(_) => "RollupPrunedPartial",
                    HashAggMode::Rollup => "Rollup",
                    HashAggMode::Partial => "Partial",
                    HashAggMode::Final => "Final",
                    HashAggMode::Single => "Single",
                };
                let _ = writeln!(
                    out,
                    "{pad}HashAggExec ({label}): keys=[{}], aggs=[{}]",
                    join_display(group_exprs),
                    join_display(aggr_exprs)
                );
            }
            PhysicalPlan::HashJoin {
                build_side,
                join_type,
                on,
                filter,
                null_equals_null,
                output_projection,
                ..
            } => {
                let ons: Vec<_> = on
                    .iter()
                    .enumerate()
                    .map(|(idx, (l, r))| {
                        let op = if null_equals_null.get(idx) == Some(&true) {
                            "IS NOT DISTINCT FROM"
                        } else {
                            "="
                        };
                        format!("{l} {op} {r}")
                    })
                    .collect();
                let proj_note = match output_projection {
                    Some((l_idxs, r_idxs)) => {
                        format!(", pruned_cols=({}+{})", l_idxs.len(), r_idxs.len())
                    }
                    None => String::new(),
                };
                let side = match build_side {
                    BuildSide::Right => ", build=right",
                    BuildSide::Left(LeftBuild::Membership { .. })
                        if *join_type == JoinType::Inner =>
                    {
                        ", build=right (filtered by grouped probe)"
                    }
                    BuildSide::Left(LeftBuild::Membership { .. }) => {
                        ", build=left (membership filter)"
                    }
                    BuildSide::Left(LeftBuild::Witness(_)) => ", build=left (witness)",
                };
                let _ = write!(
                    out,
                    "{pad}HashJoinExec ({join_type}): on=[{}]",
                    ons.join(", ")
                );
                if let Some(filter) = filter {
                    let _ = write!(out, ", filter={filter}");
                }
                let _ = writeln!(out, "{proj_note}{side}");
            }
            PhysicalPlan::AsofJoin {
                join_type,
                on,
                left_time,
                right_time,
                match_op,
                ..
            } => {
                let keys = on
                    .iter()
                    .map(|(l, r)| format!("{l} = {r}"))
                    .collect::<Vec<_>>();
                let _ = writeln!(
                    out,
                    "{pad}AsofJoinExec ({join_type:?}): on=[{}], match={left_time} {match_op} {right_time}",
                    keys.join(", ")
                );
            }
            PhysicalPlan::Sort { exprs, .. } => {
                let _ = writeln!(out, "{pad}SortExec: [{}]", join_display(exprs));
            }
            PhysicalPlan::TopN { exprs, fetch, .. } => {
                let _ = writeln!(
                    out,
                    "{pad}TopNExec: fetch={fetch}, [{}]",
                    join_display(exprs)
                );
            }
            PhysicalPlan::Limit { skip, fetch, .. } => {
                let _ = write!(out, "{pad}LimitExec: skip={skip}");
                if let Some(fetch) = fetch {
                    let _ = write!(out, ", fetch={fetch}");
                }
                out.push('\n');
            }
            PhysicalPlan::Distinct { .. } => {
                let _ = writeln!(out, "{pad}DistinctExec");
            }
            PhysicalPlan::SetOperation { op, all, .. } => {
                let _ = writeln!(out, "{pad}{op:?}Exec (all={all})");
            }
            PhysicalPlan::Union { .. } => {
                let _ = writeln!(out, "{pad}UnionExec");
            }
            PhysicalPlan::Exchange { partitioning, .. } => {
                let _ = writeln!(out, "{pad}ShuffleExchangeExec: {partitioning}");
            }
            PhysicalPlan::Unnest {
                exprs,
                fields,
                outer_on,
                ..
            } => {
                let ord = fields
                    .get(exprs.len())
                    .map(|f| format!(" WITH ORDINALITY AS {}", f.name))
                    .unwrap_or_default();
                let left = outer_on
                    .as_ref()
                    .map(|on| format!(" LEFT ON {on}"))
                    .unwrap_or_default();
                let _ = writeln!(out, "{pad}UnnestExec: {} arrays{ord}{left}", exprs.len());
            }
            PhysicalPlan::Expand { projections, .. } => {
                let _ = writeln!(out, "{pad}ExpandExec: {} grouping sets", projections.len());
            }
            PhysicalPlan::Window {
                window_exprs,
                partition_limit,
                partial,
                ..
            } => {
                let exprs = window_exprs
                    .iter()
                    .map(|w| format!("{w} AS {}", w.output_name))
                    .collect::<Vec<_>>()
                    .join(", ");
                let kind = if *partial {
                    "WindowExec (Partial)"
                } else {
                    "WindowExec"
                };
                let _ = write!(out, "{pad}{kind}: [{exprs}]");
                if let Some(limit) = partition_limit {
                    let _ = write!(out, ", partition_limit={limit}");
                }
                out.push('\n');
            }
            PhysicalPlan::WithCtes { ctes, body } => {
                let _ = writeln!(out, "{pad}WithCtesExec");
                let child_pad = pad.child(false);
                for cte in ctes {
                    let _ = writeln!(out, "{child_pad}SharedCteExec {}:", cte_label(cte.id));
                    cte.plan.fmt_node(child_pad.child(true), out, pruning);
                }
                let child_pad = pad.child(true);
                let _ = writeln!(out, "{child_pad}Body:");
                body.fmt_node(child_pad.child(true), out, pruning);
                return;
            }
            PhysicalPlan::CteRef { id, .. } => {
                let _ = writeln!(out, "{pad}CteRefExec {}", cte_label(*id));
            }
            PhysicalPlan::ExchangeSource { exchange_id, .. } => {
                let _ = writeln!(out, "{pad}ExchangeSourceExec: id={exchange_id}");
            }
            PhysicalPlan::Sink { spec, .. } => {
                let mut extras = Vec::new();
                if let Some(ref tbl) = spec.table_name {
                    extras.push(format!("table={tbl}"));
                }
                if spec.format == SinkFormat::Iceberg {
                    extras.push(format!(
                        "format_version=v{}",
                        spec.options.effective_iceberg_format_version()
                    ));
                }
                if !spec.partition_by.is_empty() {
                    extras.push(format!("partition_by=[{}]", spec.partition_by.join(", ")));
                } else if !spec.options.iceberg_partitions.is_empty() {
                    let entries = spec
                        .options
                        .iceberg_partitions
                        .iter()
                        .map(|p| {
                            if p.transform == goose_ir::PartitionTransform::Identity {
                                p.source_col.clone()
                            } else {
                                format!("{}({})", p.transform, p.source_col)
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    extras.push(format!("partition_by=[{entries}]"));
                }
                if let Some(ref codec) = spec.options.compression {
                    extras.push(format!("compression={codec}"));
                }
                if !spec.options.format_options.is_empty() {
                    extras.push(format!(
                        "format_options={:?}",
                        spec.options.format_options.keys().collect::<Vec<_>>()
                    ));
                }
                let extra_s = if extras.is_empty() {
                    String::new()
                } else {
                    format!(", {}", extras.join(", "))
                };
                let _ = writeln!(
                    out,
                    "{pad}SinkExec: format={}, mode={}, profile={}, target='{}'{extra_s}",
                    spec.format.as_str(),
                    spec.write_mode.as_str(),
                    spec.options.profile.as_str(),
                    spec.target_path
                );
            }
        }
        let mut remaining = 0usize;
        self.for_each_child(|_| remaining += 1);
        self.for_each_child(|child| {
            remaining -= 1;
            child.fmt_node(pad.child(remaining == 0), out, pruning);
        });
    }
}
