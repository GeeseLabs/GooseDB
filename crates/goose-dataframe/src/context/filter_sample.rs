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

//! Offline, versioned filter selectivity cache for cardinality estimation.
//!
//! Planning (`optimize`, `physical_plan`, `EXPLAIN`) performs zero data-file I/O:
//! cache lookups read only pre-populated entries whose recorded `table_version`
//! matches the source's current [`TableSource::statistics_version`].
//! Missing or stale entries return `None` so the planner falls back to resident
//! metadata and heuristic estimates without touching storage.
//!
//! Offline callers can populate or import versioned samples outside planning via
//! [`crate::SessionContext::collect_filter_sample`],
//! [`crate::SessionContext::collect_filter_samples_for_sql`],
//! [`crate::SessionContext::insert_filter_sample`], or
//! [`crate::SessionContext::import_filter_samples`].

use std::collections::HashMap;

use goose_exec::filter_sample::FilterSample;
use goose_exec::filter_sample::normalize_sample_filters;
use goose_exec::filter_sample::sample_filter_selectivity;
use goose_exec::filter_sample::sample_predicate_key;
use goose_ir::Expr;
use goose_ir::GlobalContext;
use goose_vector::TableSource;
use parking_lot::RwLock;

/// One offline selectivity measurement bound to a specific table statistics version.
#[derive(Debug, Clone, PartialEq)]
pub struct VersionedFilterSample {
    pub table: String,
    pub table_version: String,
    pub predicate: String,
    pub sample: FilterSample,
    pub elapsed_nanos: u64,
}

type SampleKey = (String, String);

fn valid_fraction(fraction: f64) -> bool {
    (0.0..=1.0).contains(&fraction)
}

#[derive(Default)]
pub(crate) struct FilterSampleCache {
    entries: RwLock<HashMap<SampleKey, VersionedFilterSample>>,
}

impl FilterSampleCache {
    /// Zero-I/O cache lookup used during optimization and physical planning.
    ///
    /// Takes only a shared read lock so concurrent `plan`/`EXPLAIN` calls do not contend.
    /// Returns `Some(fraction)` only when an offline entry exists for `(table, predicate)`,
    /// its `table_version` matches `current_version`, and its fraction is within `[0.0, 1.0]`.
    pub(crate) fn lookup(
        &self,
        table: &str,
        current_version: &str,
        filters: &[Expr],
    ) -> Option<f64> {
        if current_version.is_empty() {
            return None;
        }
        let terms = normalize_sample_filters(filters);
        if terms.is_empty() {
            return None;
        }
        let predicate = sample_predicate_key(&terms);
        let entries = self.entries.read();
        let entry = entries.get(&(table.to_owned(), predicate))?;
        (entry.table_version == current_version && valid_fraction(entry.sample.fraction))
            .then_some(entry.sample.fraction)
    }

    /// Explicitly collects an offline selectivity sample from `source` and caches it under
    /// `source.statistics_version()`. Never called during planning.
    pub(crate) fn collect(
        &self,
        global: &GlobalContext,
        table: &str,
        source: &dyn TableSource,
        filters: &[Expr],
    ) -> Option<VersionedFilterSample> {
        let table_version = source.statistics_version()?;
        if table_version.is_empty() {
            return None;
        }
        let terms = normalize_sample_filters(filters);
        if terms.is_empty() {
            return None;
        }
        let predicate = sample_predicate_key(&terms);
        let start = global.now_unix_nanos();
        let sample = sample_filter_selectivity(source, &terms)?;
        if !valid_fraction(sample.fraction) {
            return None;
        }
        let elapsed_nanos = u64::try_from(global.now_unix_nanos() - start).unwrap_or(0);
        let entry = VersionedFilterSample {
            table: table.to_owned(),
            table_version,
            predicate: predicate.clone(),
            sample,
            elapsed_nanos,
        };
        self.entries
            .write()
            .insert((table.to_owned(), predicate), entry.clone());
        Some(entry)
    }

    pub(crate) fn insert(
        &self,
        table: String,
        table_version: String,
        filters: &[Expr],
        sample: FilterSample,
    ) -> Option<VersionedFilterSample> {
        if table.is_empty() || table_version.is_empty() || !valid_fraction(sample.fraction) {
            return None;
        }
        let terms = normalize_sample_filters(filters);
        if terms.is_empty() {
            return None;
        }
        let predicate = sample_predicate_key(&terms);
        let entry = VersionedFilterSample {
            table: table.clone(),
            table_version,
            predicate: predicate.clone(),
            sample,
            elapsed_nanos: 0,
        };
        self.entries
            .write()
            .insert((table, predicate), entry.clone());
        Some(entry)
    }

    pub(crate) fn import(&self, entries: impl IntoIterator<Item = VersionedFilterSample>) {
        let mut map = self.entries.write();
        for entry in entries {
            if !entry.table.is_empty()
                && !entry.table_version.is_empty()
                && !entry.predicate.is_empty()
                && valid_fraction(entry.sample.fraction)
            {
                map.insert((entry.table.clone(), entry.predicate.clone()), entry);
            }
        }
    }

    pub(crate) fn snapshot(&self) -> Vec<VersionedFilterSample> {
        let mut out: Vec<_> = self.entries.read().values().cloned().collect();
        out.sort_by(|a, b| (&a.table, &a.predicate).cmp(&(&b.table, &b.predicate)));
        out
    }

    pub(crate) fn clear(&self) {
        self.entries.write().clear();
    }
}
