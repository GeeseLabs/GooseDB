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

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use goose_control::catalog_refresh::location_stamps;
use goose_control::catalog_refresh::stamp_probe_concurrency;
use goose_io::BoxFuture;
use goose_io::IoError;
use goose_io::ObjectStore;

/// Versions `s3://fixture/part-<n>` as length `n` and version `10 * n`, leaving part 13
/// unversioned. Each probe yields once so concurrent probes overlap.
#[derive(Default)]
struct VersionedStore {
    in_flight: AtomicUsize,
    peak: AtomicUsize,
    probes: AtomicUsize,
}

impl ObjectStore for VersionedStore {
    fn version<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async move {
            self.probes.fetch_add(1, Ordering::Relaxed);
            let now = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
            self.peak.fetch_max(now, Ordering::AcqRel);
            tokio::task::yield_now().await;
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            let n: u64 = key.rsplit('-').next().unwrap().parse().unwrap();
            Ok((n != 13).then_some((n, 10 * n)))
        })
    }

    fn file_len<'a>(&'a self, _: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async { Ok(0) })
    }

    fn get_range<'a>(
        &'a self,
        _: &'a str,
        _: u64,
        _: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async { Ok(Bytes::new()) })
    }
}

#[test]
fn remote_location_stamps_probe_concurrently_and_stay_sorted() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let local = dir.join("local.parquet");
    std::fs::write(&local, b"fixture").unwrap();
    let local = local.to_string_lossy().into_owned();
    let part = |n: u64| format!("s3://fixture/part-{n}");

    let parts = (0..150).rev().filter(|&n| n != 13);
    let mut locations: Vec<String> = parts.clone().map(part).collect();
    locations.insert(40, local.clone());
    let store = Arc::new(VersionedStore::default());
    let opened = Arc::clone(&store);
    let stamps = location_stamps(&locations, |_| Ok(opened as Arc<dyn ObjectStore>))
        .unwrap()
        .unwrap();
    let mut expected: Vec<_> = parts.map(|n| (part(n), n, 10 * n)).collect();
    expected.push(goose_control::catalog_refresh::file_stamp(local.clone().into()).unwrap());
    expected.sort();
    assert_eq!(stamps, expected);
    assert_eq!(
        store.peak.load(Ordering::Acquire),
        stamp_probe_concurrency()
    );
    assert_eq!(store.in_flight.load(Ordering::Acquire), 0);

    // One unversioned object makes the whole listing unstamped.
    locations.push(part(13));
    let store = Arc::new(VersionedStore::default());
    let opened = Arc::clone(&store);
    assert_eq!(
        location_stamps(&locations, |_| Ok(opened as Arc<dyn ObjectStore>)).unwrap(),
        None
    );
    assert_eq!(store.probes.load(Ordering::Relaxed), 150);
    std::fs::remove_dir_all(dir).unwrap();
}
