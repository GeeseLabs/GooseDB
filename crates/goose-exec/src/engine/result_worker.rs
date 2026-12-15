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

use std::io;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;

use parking_lot::Mutex;

use crate::error::ExecError;
use crate::metrics::ExecutionProfile;

type Profile = Option<Box<ExecutionProfile>>;
type Job = Box<dyn FnOnce() -> Profile + Send>;

struct Worker {
    jobs: mpsc::Sender<Job>,
    results: mpsc::Receiver<Profile>,
    thread: thread::JoinHandle<()>,
}

impl Worker {
    fn spawn() -> io::Result<Self> {
        let (jobs, queue) = mpsc::channel::<Job>();
        let (completed, results) = mpsc::channel();
        // Match the 8 MiB main-thread stack so deeply nested correlated/CTE plans never
        // overflow the 2 MiB default Rust thread stack in unoptimized builds.
        const RESULT_WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;
        let thread = thread::Builder::new()
            .name("goose-result".into())
            .stack_size(RESULT_WORKER_STACK_BYTES)
            .spawn(move || {
                for job in queue {
                    if completed.send(job()).is_err() {
                        break;
                    }
                }
            })?;
        Ok(Self {
            jobs,
            results,
            thread,
        })
    }

    fn stop(self) {
        drop(self.jobs);
        let _ = self.thread.join();
    }
}

/// A slow reader can park its producer on output credit. Limit the number
/// retained between streams, while letting each live stream make progress.
pub(super) struct ResultWorkers {
    idle: Mutex<Vec<Worker>>,
    max_idle: usize,
}

impl ResultWorkers {
    pub(super) fn new(max_idle: usize) -> Self {
        Self {
            idle: Mutex::new(Vec::new()),
            max_idle,
        }
    }

    pub(super) fn start(
        self: &Arc<Self>,
        run: impl FnOnce() -> Profile + Send + 'static,
    ) -> io::Result<ResultProducer> {
        let idle = self.idle.lock().pop();
        let worker = match idle {
            Some(worker) => worker,
            None => Worker::spawn()?,
        };
        worker
            .jobs
            .send(Box::new(run))
            .map_err(|_| io::Error::other("Result worker stopped"))?;
        Ok(ResultProducer {
            worker,
            pool: self.clone(),
        })
    }
}

impl Drop for ResultWorkers {
    fn drop(&mut self) {
        for worker in self.idle.get_mut().drain(..) {
            worker.stop();
        }
    }
}

pub(super) struct ResultProducer {
    worker: Worker,
    pool: Arc<ResultWorkers>,
}

impl ResultProducer {
    /// Waits for the job and returns what it reported. A worker that stopped before
    /// reporting, because its job panicked outside every panic boundary, is an error.
    pub(super) fn finish(self) -> Result<Profile, ExecError> {
        let Self { worker, pool } = self;
        let Ok(profile) = worker.results.recv() else {
            worker.stop();
            return Err(ExecError::internal(
                "Result producer stopped without reporting its outcome",
            ));
        };
        {
            let mut idle = pool.idle.lock();
            if idle.len() < pool.max_idle {
                idle.push(worker);
                return Ok(profile);
            }
        }
        worker.stop();
        Ok(profile)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_parked_reader_does_not_block_another_producer() {
        let pool = Arc::new(ResultWorkers::new(1));
        let (release, wait) = mpsc::channel();
        let parked = pool
            .start(move || {
                wait.recv().unwrap();
                None
            })
            .unwrap();

        let (ids, observed) = mpsc::channel();
        for _ in 0..2 {
            let ids = ids.clone();
            let producer = pool
                .start(move || {
                    ids.send(thread::current().id()).unwrap();
                    None
                })
                .unwrap();
            producer.finish().unwrap();
        }
        assert_eq!(observed.recv().unwrap(), observed.recv().unwrap());
        release.send(()).unwrap();
        parked.finish().unwrap();
        assert_eq!(pool.idle.lock().len(), 1);
    }

    #[test]
    fn a_panicked_producer_is_discarded() {
        let pool = Arc::new(ResultWorkers::new(1));
        let failed = pool.start(|| panic!("injected producer failure")).unwrap();
        let error = failed.finish().unwrap_err();
        assert_eq!(error.code, goose_common::ErrorCode::Internal);
        assert!(pool.idle.lock().is_empty());
        pool.start(|| None).unwrap().finish().unwrap();
        assert_eq!(pool.idle.lock().len(), 1);
    }
}
