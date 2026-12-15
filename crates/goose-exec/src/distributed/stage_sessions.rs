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

//! Parked stage continuations must remain visible to worker admission. A fixed pool of
//! blocking RPC handlers would hide all demands behind its first few long-lived stages.
use std::collections::VecDeque;
use std::sync::Arc;
use std::thread::Builder;
use std::thread::JoinHandle;

use parking_lot::Condvar;
use parking_lot::Mutex;

struct Sessions<T> {
    queued: VecDeque<T>,
    live: usize,
    idle: usize,
    stopped: bool,
    handles: Vec<JoinHandle<()>>,
}

pub(super) struct StageSessions<T> {
    limit: usize,
    warm: usize,
    state: Mutex<Sessions<T>>,
    changed: Condvar,
    run: Box<dyn Fn(T) + Send + Sync>,
}

impl<T: Send + 'static> StageSessions<T> {
    pub(super) fn new(
        limit: usize,
        warm: usize,
        run: impl Fn(T) + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            limit,
            warm,
            state: Mutex::new(Sessions {
                queued: VecDeque::new(),
                live: 0,
                idle: 0,
                stopped: false,
                handles: Vec::new(),
            }),
            changed: Condvar::new(),
            run: Box::new(run),
        })
    }

    pub(super) fn push(self: &Arc<Self>, item: T) -> Result<(), T> {
        let mut state = self.state.lock();
        if state.stopped {
            return Err(item);
        }
        if state.queued.len() >= state.idle {
            if state.live >= self.limit {
                return Err(item);
            }
            let sessions = self.clone();
            let context = goose_common::GlobalContext::current();
            let Ok(handle) = Builder::new().name("goose-stage".into()).spawn(move || {
                let _context = context.enter();
                sessions.serve();
            }) else {
                return Err(item);
            };
            state.live += 1;
            state.handles.retain(|h| !h.is_finished());
            state.handles.push(handle);
        }
        state.queued.push_back(item);
        self.changed.notify_one();
        Ok(())
    }

    fn serve(&self) {
        let mut state = self.state.lock();
        loop {
            if state.stopped {
                break;
            }
            if let Some(item) = state.queued.pop_front() {
                drop(state);
                // An unwinding stage closes its reply handle. Retire its stack without
                // leaking admission capacity for subsequent requests.
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| (self.run)(item)));
                state = self.state.lock();
            } else if state.idle >= self.warm {
                break;
            } else {
                state.idle += 1;
                self.changed.wait(&mut state);
                state.idle -= 1;
            }
        }
        state.live -= 1;
    }

    pub(super) fn close(&self) {
        let handles = {
            let mut state = self.state.lock();
            state.stopped = true;
            state.queued.clear();
            self.changed.notify_all();
            std::mem::take(&mut state.handles)
        };
        for handle in handles {
            let _ = handle.join();
        }
    }
}
