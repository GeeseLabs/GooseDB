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

use std::collections::BTreeMap;
use std::ops::Bound::Excluded;
use std::ops::Bound::Unbounded;

use parking_lot::Mutex;

use super::JobRecord;
use super::JobState;
use crate::ControlError;

pub trait JobStore: Send + Sync {
    fn create(&self, job: &JobRecord) -> exn::Result<(), ControlError>;
    fn update(&self, job: &JobRecord) -> exn::Result<(), ControlError>;
    fn get(&self, id: &str) -> Option<JobRecord>;
    fn contains(&self, id: &str) -> bool {
        self.get(id).is_some()
    }
    fn list(&self, state: Option<JobState>, limit: usize) -> Vec<JobRecord>;
    /// Return a bounded page and its matching total from one snapshot.
    fn list_page(&self, state: Option<JobState>, limit: usize) -> (Vec<JobRecord>, usize) {
        let mut rows = self.list(state, usize::MAX);
        let total = rows.len();
        rows.truncate(limit);
        (rows, total)
    }
    fn list_tenant_page(
        &self,
        state: Option<JobState>,
        limit: usize,
        tenant: Option<&str>,
    ) -> (Vec<JobRecord>, usize) {
        let Some(id) = tenant else {
            return self.list_page(state, limit);
        };
        let mut rows = self.list(state, usize::MAX);
        rows.retain(|r| r.tenant_id == id);
        let total = rows.len();
        rows.truncate(limit);
        (rows, total)
    }
    fn list_owner_page(
        &self,
        state: Option<JobState>,
        limit: usize,
        tenant: Option<&str>,
        subject: Option<&str>,
    ) -> (Vec<JobRecord>, usize) {
        let Some(subject) = subject else {
            return self.list_tenant_page(state, limit, tenant);
        };
        let mut records = self.list(state, usize::MAX);
        records.retain(|r| r.owner_subject == subject && tenant.is_none_or(|id| id == r.tenant_id));
        let total = records.len();
        records.truncate(limit);
        (records, total)
    }
    /// The total includes matching records on both sides of the cursor.
    fn list_before(
        &self,
        state: Option<JobState>,
        limit: usize,
        tenant: Option<&str>,
        subject: Option<&str>,
        cursor: Option<&str>,
    ) -> (Vec<JobRecord>, usize) {
        let Some(cursor) = cursor else {
            return self.list_owner_page(state, limit, tenant, subject);
        };
        let (mut rows, total) = self.list_owner_page(state, usize::MAX, tenant, subject);
        rows.retain(|r| r.job_id.as_str() < cursor);
        rows.truncate(limit);
        (rows, total)
    }
    fn find_for_owner(&self, tenant: &str, subject: &str, key: &str) -> Option<JobRecord> {
        self.list(None, usize::MAX).into_iter().find(|r| {
            r.tenant_id == tenant
                && r.owner_subject == subject
                && r.idempotency_key.as_deref() == Some(key)
        })
    }
    fn find_by_idempotency_key(&self, key: &str) -> Option<JobRecord>;
    fn find_for_tenant(&self, tenant: &str, key: &str) -> Option<JobRecord> {
        self.list(None, usize::MAX)
            .into_iter()
            .find(|j| j.tenant_id == tenant && j.idempotency_key.as_deref() == Some(key))
    }
}

type Index = BTreeMap<String, JobRecord>;
fn list(index: &Index, state: Option<JobState>, limit: usize) -> Vec<JobRecord> {
    index
        .values()
        .rev()
        .filter(|j| state.is_none_or(|s| j.state == s))
        .take(limit)
        .cloned()
        .collect()
}
fn page(index: &Index, state: Option<JobState>, limit: usize) -> (Vec<JobRecord>, usize) {
    let total = state.map_or_else(
        || index.len(),
        |s| index.values().filter(|j| j.state == s).count(),
    );
    (list(index, state, limit), total)
}
fn keyed(index: &Index, tenant: &str, subject: Option<&str>, key: &str) -> Option<JobRecord> {
    index
        .values()
        .find(|j| {
            j.tenant_id == tenant
                && subject.is_none_or(|s| s == j.owner_subject)
                && j.idempotency_key.as_deref() == Some(key)
        })
        .cloned()
}
fn check(index: &Index, job: &JobRecord, create: bool) -> exn::Result<(), ControlError> {
    if index.contains_key(&job.job_id) == create {
        return Err(exn::Exn::new(ControlError::cas_conflict("Job ID conflict")));
    }
    if create
        && job
            .idempotency_key
            .as_deref()
            .is_some_and(|k| keyed(index, &job.tenant_id, Some(&job.owner_subject), k).is_some())
    {
        return Err(exn::Exn::new(ControlError::cas_conflict(
            "Job idempotency key already exists",
        )));
    }
    Ok(())
}

pub struct MemoryJobStore {
    rows: Mutex<Index>,
    capacity: usize,
}
impl MemoryJobStore {
    pub fn new(capacity: usize) -> Self {
        Self {
            rows: Mutex::default(),
            capacity: capacity.max(1),
        }
    }
}
impl JobStore for MemoryJobStore {
    fn create(&self, j: &JobRecord) -> exn::Result<(), ControlError> {
        let mut rows = self.rows.lock();
        check(&rows, j, true)?;
        if rows.len() >= self.capacity {
            let oldest = rows
                .values()
                .find(|r| r.state.terminal())
                .ok_or_else(|| ControlError::internal("Job capacity reached"))?
                .job_id
                .clone();
            rows.remove(&oldest);
        }
        rows.insert(j.job_id.clone(), j.clone());
        Ok(())
    }
    fn update(&self, j: &JobRecord) -> exn::Result<(), ControlError> {
        let mut rows = self.rows.lock();
        check(&rows, j, false)?;
        rows.insert(j.job_id.clone(), j.clone());
        Ok(())
    }
    fn get(&self, id: &str) -> Option<JobRecord> {
        self.rows.lock().get(id).cloned()
    }
    fn contains(&self, id: &str) -> bool {
        self.rows.lock().contains_key(id)
    }
    fn list(&self, s: Option<JobState>, n: usize) -> Vec<JobRecord> {
        list(&self.rows.lock(), s, n)
    }
    fn list_page(&self, state: Option<JobState>, limit: usize) -> (Vec<JobRecord>, usize) {
        page(&self.rows.lock(), state, limit)
    }
    fn list_tenant_page(
        &self,
        state: Option<JobState>,
        limit: usize,
        tenant: Option<&str>,
    ) -> (Vec<JobRecord>, usize) {
        self.list_owner_page(state, limit, tenant, None)
    }
    fn list_owner_page(
        &self,
        state: Option<JobState>,
        limit: usize,
        tenant: Option<&str>,
        subject: Option<&str>,
    ) -> (Vec<JobRecord>, usize) {
        self.list_before(state, limit, tenant, subject, None)
    }
    fn list_before(
        &self,
        state: Option<JobState>,
        limit: usize,
        tenant: Option<&str>,
        subject: Option<&str>,
        cursor: Option<&str>,
    ) -> (Vec<JobRecord>, usize) {
        let index = self.rows.lock();
        let matches = |job: &&JobRecord| {
            tenant.is_none_or(|id| id == job.tenant_id)
                && subject.is_none_or(|id| id == job.owner_subject)
                && state.is_none_or(|s| s == job.state)
        };
        let total = if state.is_none() && tenant.is_none() && subject.is_none() {
            index.len()
        } else {
            index.values().filter(matches).count()
        };
        let rows = index
            .range::<str, _>((Unbounded, cursor.map_or(Unbounded, Excluded)))
            .rev()
            .map(|(_, job)| job)
            .filter(matches)
            .take(limit)
            .cloned()
            .collect();
        (rows, total)
    }
    fn find_for_owner(&self, tenant: &str, subject: &str, key: &str) -> Option<JobRecord> {
        keyed(&self.rows.lock(), tenant, Some(subject), key)
    }
    fn find_by_idempotency_key(&self, k: &str) -> Option<JobRecord> {
        self.find_for_tenant(goose_ir::tenant::DEFAULT_TENANT_ID, k)
    }
    fn find_for_tenant(&self, tenant: &str, key: &str) -> Option<JobRecord> {
        keyed(&self.rows.lock(), tenant, None, key)
    }
}
