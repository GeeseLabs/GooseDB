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

use api::profile::memory::*;
use goose_cli::test_utils as api;

#[cfg(target_os = "linux")]
#[test]
fn parses_proc_statm_and_status_fields() {
    assert_eq!(
        parse_statm_rss_bytes("12345 2048 100 10 0 500 0\n", 4096),
        Some(2048 * 4096)
    );
    assert_eq!(parse_statm_rss_bytes("12345", 4096), None);
    let status = "Name:\tgoose\nVmPeak:\t100000 kB\nVmHWM:\t  65536 kB\nVmRSS:\t 32768 kB\n";
    assert_eq!(parse_status_vm_hwm_bytes(status), Some(65536 * 1024));
    assert_eq!(parse_status_vm_hwm_bytes("Name:\tgoose\n"), None);
}

#[cfg(all(
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#[test]
fn jemalloc_stats_track_global_allocator_instance() {
    // Isolate from concurrent tests so `stats.allocated` deltas reflect only this allocation.
    const CHILD: &str = "GOOSE_TEST_JEMALLOC_STATS_ISOLATED";
    if goose_ir::GlobalContext::current()
        .env_var_os(CHILD)
        .is_none()
    {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "unit::profile_memory::jemalloc_stats_track_global_allocator_instance",
            ])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }

    let before = read_jemalloc_stats().expect("jemalloc stats available on linux gnu");
    assert!(before.resident >= before.active);
    assert!(before.active >= before.allocated);

    // Allocate 8 MiB via Rust's global allocator and touch pages so both jemalloc
    // `stats.allocated` and OS RSS observe the same allocator instance.
    let buf = std::hint::black_box(vec![0x5Au8; 8 * 1024 * 1024]);
    let during = read_jemalloc_stats().expect("jemalloc stats during allocation");
    assert!(
        during.allocated >= before.allocated.saturating_add(7 * 1024 * 1024),
        "expected stats.allocated to reflect 8 MiB Vec allocation (before={}, during={})",
        before.allocated,
        during.allocated
    );
    drop(buf);
    let after = read_jemalloc_stats().expect("jemalloc stats after drop");
    assert!(
        after.allocated <= during.allocated.saturating_sub(7 * 1024 * 1024),
        "expected stats.allocated to drop after freeing 8 MiB Vec (during={}, after={})",
        during.allocated,
        after.allocated
    );
}
