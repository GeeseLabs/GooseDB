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

//! Rust allocation for the embedded library and the CLI that links it.
//! Foreign buffers keep their producer's release callback.

#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// SF10 Iceberg Q18, eight query threads, 1,536 MiB query budget.
// macOS arm64 retains System: hot median 8.32 s vs 9.43 s at 5 s decay.
// The Linux configurations use one arena per available CPU and purge on idle.
#[cfg(not(feature = "jemalloc-profiling"))]
const OPTIONS: &[u8] = if cfg!(target_arch = "aarch64") {
    // With 64 KiB allocator pages, 1 s peaked at 2,231 MiB (3.65 s hot).
    // At 5 s the hot phase reached 3,100 MiB on the same 4 KiB kernel.
    b"background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0,narenas_ratio:1\0"
} else {
    // On x86-64, 5 s used 2,743 MiB hot and took 4.25 s, versus 5.52 s
    // with glibc. At 10 s the hot peak reached 3,172 MiB.
    b"background_thread:true,dirty_decay_ms:5000,muzzy_decay_ms:0,narenas_ratio:1\0"
};

// Opt-in heap profiling build: keep `prof_active:false` at startup so profiling stays dormant
// until `goose profile --memory` enables it for a single query window.
#[cfg(feature = "jemalloc-profiling")]
const OPTIONS: &[u8] = if cfg!(target_arch = "aarch64") {
    b"background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0,narenas_ratio:1,prof:true,prof_active:false,lg_prof_sample:19\0"
} else {
    b"background_thread:true,dirty_decay_ms:5000,muzzy_decay_ms:0,narenas_ratio:1,prof:true,prof_active:false,lg_prof_sample:19\0"
};

// SAFETY: This is the sole definition of the prefixed jemalloc configuration symbol.
// It points to a static NUL-terminated string at startup.
#[unsafe(export_name = "_rjem_malloc_conf")]
static MALLOC_CONF: &u8 = &OPTIONS[0];
