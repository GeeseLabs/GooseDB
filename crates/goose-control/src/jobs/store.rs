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
use std::sync::Arc;

use goose_io::OpenDalObjectStore;
use goose_ir::ErrorCode;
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

pub(super) struct ObjectStoreJobStore {
    pub coordinator_id: String,
    pub hot: Arc<dyn JobStore>,
    pub remote: Arc<OpenDalObjectStore>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Binding {
    job_id: String,
    payload_hash: Option<String>,
}

impl ObjectStoreJobStore {
    fn root(&self) -> &str {
        self.remote.root_uri().expect("state root")
    }

    fn binding(&self, tenant: &str, subject: &str, key: &str) -> String {
        let mut hash = blake3::Hasher::new();
        for part in [tenant, subject, key] {
            hash.update(&(part.len() as u64).to_le_bytes());
            hash.update(part.as_bytes());
        }
        format!(
            "{}/idempotency/{}.json",
            self.root(),
            hash.finalize().to_hex()
        )
    }

    fn job_path(&self, id: &str) -> String {
        format!("{}/jobs/{id}.json", self.root())
    }

    // Only a confirmed missing object permits recovery of a dangling binding.
    fn read<T: serde::de::DeserializeOwned>(
        &self,
        path: String,
    ) -> exn::Result<Option<T>, ControlError> {
        let store = self.remote.clone();
        match goose_io::run_io(async move { store.read_all(&path).await }) {
            Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|e| {
                ControlError::internal(format!("Invalid coordinator state: {e}")).into()
            }),
            Err(e) if e.code == ErrorCode::TableNotFound => Ok(None),
            Err(e) => Err(ControlError::from_io(e)),
        }
    }

    fn persist(&self, job: &JobRecord) -> exn::Result<(), ControlError> {
        let path = self.job_path(&job.job_id);
        let bytes = serde_json::to_vec(job).map_err(|e| ControlError::internal(e.to_string()))?;
        let store = self.remote.clone();
        goose_io::run_io(async move { store.write_all(&path, bytes).await })
            .map_err(ControlError::from_io)
    }

    fn discard(&self, path: String) {
        let store = self.remote.clone();
        if let Err(e) = goose_io::run_io(async move { store.delete_object(&path).await }) {
            log::warn!("Cannot remove unclaimed coordinator state: {e}");
        }
    }

    fn interrupted(&self, mut job: JobRecord) -> JobRecord {
        job.result_uri = None;
        job.finish(
            JobState::Failed,
            Some((
                ErrorCode::Transport,
                "Coordinator restarted before job completed".into(),
            )),
        );
        if let Err(e) = self.persist(&job) {
            log::warn!("Cannot persist recovered job: {e}");
        }
        job
    }

    fn load(&self, id: &str, missing: impl FnOnce() -> Option<JobRecord>) -> Option<JobRecord> {
        if let Some(job) = self.hot.get(id) {
            return Some(job);
        }
        if !super::is_valid_job_id(id) {
            return None;
        }
        let job = match self.read::<JobRecord>(self.job_path(id)) {
            Ok(Some(job)) if job.job_id != id => return None,
            Ok(Some(job)) if job.state.terminal() => job,
            // Our initial PUT may be visible before the claim or hot insertion.
            Ok(Some(job)) if job.coordinator_id == self.coordinator_id => return self.hot.get(id),
            Ok(Some(job)) => self.interrupted(job),
            Ok(None) => self.interrupted(missing()?),
            Err(e) => {
                log::warn!("Cannot read coordinator state: {e}");
                return None;
            }
        };
        let _ = self.hot.create(&job);
        Some(job)
    }
}

impl JobStore for ObjectStoreJobStore {
    fn create(&self, job: &JobRecord) -> exn::Result<(), ControlError> {
        let Some(key) = &job.idempotency_key else {
            return self.hot.create(job);
        };
        let path = self.binding(&job.tenant_id, &job.owner_subject, key);
        let bytes = serde_json::to_vec(&Binding {
            job_id: job.job_id.clone(),
            payload_hash: job.payload_hash.clone(),
        })
        .map_err(|e| ControlError::internal(e.to_string()))?;
        // Every visible claim must point to a recoverable record before dispatch.
        self.persist(job)?;
        let store = self.remote.clone();
        let claim = path.clone();
        if let Err(e) =
            goose_io::run_io(async move { store.write_if_not_exists(&claim, bytes).await })
        {
            self.discard(self.job_path(&job.job_id));
            return Err(ControlError::from_io(e));
        }
        if let Err(e) = self.hot.create(job) {
            self.discard(path);
            self.discard(self.job_path(&job.job_id));
            return Err(e);
        }
        Ok(())
    }

    fn update(&self, job: &JobRecord) -> exn::Result<(), ControlError> {
        if job.state.terminal()
            && let Err(e) = self.persist(job)
        {
            let mut failed = job.clone();
            failed.result_uri = None;
            failed.finish(
                JobState::Failed,
                Some((e.code, "Cannot persist job state".into())),
            );
            self.hot.update(&failed)?;
            return Err(e);
        }
        self.hot.update(job)
    }

    fn get(&self, id: &str) -> Option<JobRecord> {
        self.load(id, || None)
    }

    fn contains(&self, id: &str) -> bool {
        self.hot.contains(id)
    }

    fn find_for_owner(&self, tenant: &str, subject: &str, key: &str) -> Option<JobRecord> {
        self.hot.find_for_owner(tenant, subject, key).or_else(|| {
            let entry: Binding = self
                .read(self.binding(tenant, subject, key))
                .inspect_err(|e| log::warn!("Cannot read idempotency binding: {e}"))
                .ok()??;
            self.load(&entry.job_id, || {
                // Older claims can outlive their record. Preserve the original ID
                // and hash so a retry cannot execute the same SQL a second time.
                let mut job = JobRecord::new(entry.job_id.clone(), &super::JobRequest::default());
                job.coordinator_id = self.coordinator_id.clone();
                job.tenant_id = tenant.into();
                job.owner_subject = subject.into();
                job.idempotency_key = Some(key.into());
                job.payload_hash = entry.payload_hash.clone();
                Some(job)
            })
            .filter(|j| {
                j.tenant_id == tenant
                    && j.owner_subject == subject
                    && j.idempotency_key.as_deref() == Some(key)
                    && j.payload_hash == entry.payload_hash
            })
        })
    }

    fn list(&self, state: Option<JobState>, limit: usize) -> Vec<JobRecord> {
        self.hot.list(state, limit)
    }

    fn list_page(&self, state: Option<JobState>, limit: usize) -> (Vec<JobRecord>, usize) {
        self.hot.list_page(state, limit)
    }

    fn list_tenant_page(
        &self,
        state: Option<JobState>,
        limit: usize,
        tenant: Option<&str>,
    ) -> (Vec<JobRecord>, usize) {
        self.hot.list_tenant_page(state, limit, tenant)
    }

    fn list_owner_page(
        &self,
        state: Option<JobState>,
        limit: usize,
        tenant: Option<&str>,
        subject: Option<&str>,
    ) -> (Vec<JobRecord>, usize) {
        self.hot.list_owner_page(state, limit, tenant, subject)
    }

    fn list_before(
        &self,
        state: Option<JobState>,
        limit: usize,
        tenant: Option<&str>,
        subject: Option<&str>,
        cursor: Option<&str>,
    ) -> (Vec<JobRecord>, usize) {
        self.hot.list_before(state, limit, tenant, subject, cursor)
    }

    fn find_by_idempotency_key(&self, key: &str) -> Option<JobRecord> {
        self.hot.find_by_idempotency_key(key)
    }
}
