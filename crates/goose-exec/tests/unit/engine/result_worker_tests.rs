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
    assert_eq!(error.code, goose_ir::ErrorCode::Internal);
    assert!(pool.idle.lock().is_empty());
    pool.start(|| None).unwrap().finish().unwrap();
    assert_eq!(pool.idle.lock().len(), 1);
}
