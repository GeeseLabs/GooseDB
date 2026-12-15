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

//! Physical per-node resource limits, recommended Flock profiles, and local capacity checks.

use serde::Serialize;

use crate::config::ByteSize;
use crate::error::CliError;
use crate::output::stdout_line;

const GIB: usize = 1 << 30;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct NodeLimits {
    pub threads: usize,
    pub memory_bytes: Option<usize>,
}

#[derive(Clone, Copy, Debug, Serialize)]
struct RecommendedProfile {
    name: &'static str,
    threads: usize,
    memory_bytes: usize,
    description: &'static str,
}

const PROFILES: [RecommendedProfile; 4] = [
    RecommendedProfile {
        name: "dev",
        threads: 2,
        memory_bytes: 2 * GIB,
        description: "Lightweight local development and agent workflows",
    },
    RecommendedProfile {
        name: "small",
        threads: 4,
        memory_bytes: 8 * GIB,
        description: "Interactive queries on moderate datasets",
    },
    RecommendedProfile {
        name: "medium",
        threads: 8,
        memory_bytes: 32 * GIB,
        description: "Heavy analytical queries and multi-table joins",
    },
    RecommendedProfile {
        name: "large",
        threads: 16,
        memory_bytes: 64 * GIB,
        description: "Large-scale batch and high-concurrency workloads",
    },
];

fn lookup_profile(name: &str) -> exn::Result<RecommendedProfile, CliError> {
    PROFILES
        .into_iter()
        .find(|p| p.name.eq_ignore_ascii_case(name))
        .ok_or_else(|| {
            CliError::invalid_arg(format!(
                "Unknown Flock profile '{name}'. Expected one of: dev, small, medium, large (run 'goose flock profiles')"
            ))
            .into()
        })
}

fn max_local_nodes(
    threads: usize,
    memory_bytes: Option<usize>,
    cores: usize,
    bytes: Option<usize>,
) -> usize {
    let cpu_cap = cores / threads;
    let mem_cap = match (memory_bytes, bytes) {
        (Some(req), Some(avail)) => avail / req,
        _ => usize::MAX,
    };
    cpu_cap.min(mem_cap)
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct LocalFlockSpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    pub threads: usize,
    pub memory_bytes: Option<usize>,
    pub min_workers: usize,
    pub max_workers: usize,
}

impl LocalFlockSpec {
    pub(crate) fn resolve(
        profile: Option<&str>,
        threads: Option<usize>,
        memory_limit: Option<ByteSize>,
        min_workers: usize,
        max_workers: usize,
    ) -> exn::Result<Self, CliError> {
        if min_workers > max_workers {
            exn::bail!(CliError::invalid_arg(format!(
                "Expected --min-workers ({min_workers}) to be <= --max-workers ({max_workers})"
            )));
        }
        let preset = profile.map(lookup_profile).transpose()?;
        let explicit_memory = match memory_limit {
            Some(size) => {
                let bytes = size.as_usize()?;
                if bytes == 0 {
                    exn::bail!(CliError::invalid_arg(
                        "Expected --memory-limit to be greater than 0"
                    ));
                }
                Some(bytes)
            }
            None => None,
        };
        if threads == Some(0) {
            exn::bail!(CliError::invalid_arg(
                "Expected --threads to be greater than 0"
            ));
        }

        let host = goose_common::GlobalContext::current();
        let cores = host.available_parallelism();
        let host_mem = host.memory_capacity_bytes();
        let total_nodes = max_workers.saturating_add(1);

        let resolved_threads = threads
            .or_else(|| preset.map(|p| p.threads))
            .unwrap_or_else(|| (cores / total_nodes).max(1));
        let resolved_memory = explicit_memory.or_else(|| preset.map(|p| p.memory_bytes));

        let capacity = max_local_nodes(resolved_threads, resolved_memory, cores, host_mem);
        if total_nodes > capacity {
            let mem_desc = resolved_memory
                .map(|m| format!(" and {}", format_bytes(m)))
                .unwrap_or_default();
            exn::bail!(CliError::invalid_arg(format!(
                "Requested {total_nodes} local node(s) (1 coordinator + {max_workers} max workers) with {resolved_threads} thread(s){mem_desc} per node exceeds local capacity ({capacity} node(s) fit on this host). Lower --threads, --memory-limit, or --max-workers."
            )));
        }

        Ok(Self {
            profile: preset.map(|p| p.name.to_owned()),
            threads: resolved_threads,
            memory_bytes: resolved_memory,
            min_workers,
            max_workers,
        })
    }
}

pub(crate) fn format_bytes(bytes: usize) -> String {
    for (suffix, shift) in [("TiB", 40usize), ("GiB", 30), ("MiB", 20), ("KiB", 10)] {
        let unit = 1usize << shift;
        if bytes.is_multiple_of(unit) {
            return format!("{}{suffix}", bytes >> shift);
        }
    }
    format!("{bytes}B")
}

pub(crate) fn show_profiles(
    json: bool,
    profile: Option<&str>,
    threads: Option<usize>,
    memory_limit: Option<ByteSize>,
    min_workers: usize,
    max_workers: usize,
) -> exn::Result<(), CliError> {
    let host = goose_common::GlobalContext::current();
    let cores = host.available_parallelism();
    let host_mem = host.memory_capacity_bytes();
    let has_request = profile.is_some()
        || threads.is_some()
        || memory_limit.is_some()
        || min_workers > 0
        || max_workers > 0;
    let resolved = if has_request {
        Some(LocalFlockSpec::resolve(
            profile,
            threads,
            memory_limit,
            min_workers,
            max_workers,
        )?)
    } else {
        None
    };

    if json {
        let profiles: Vec<_> = PROFILES
            .into_iter()
            .map(|p| {
                let nodes = max_local_nodes(p.threads, Some(p.memory_bytes), cores, host_mem);
                serde_json::json!({
                    "name": p.name,
                    "threads": p.threads,
                    "memory_bytes": p.memory_bytes,
                    "memory_limit": format_bytes(p.memory_bytes),
                    "description": p.description,
                    "fits_locally": nodes > 0,
                    "max_local_workers": nodes.saturating_sub(1),
                })
            })
            .collect();
        return stdout_line(format_args!(
            "{}",
            serde_json::json!({
                "profiles": profiles,
                "resolved": resolved,
                "host": {
                    "cpu": cores,
                    "memory_bytes": host_mem,
                }
            })
        ));
    }

    if let Some(spec) = resolved {
        let mem = spec
            .memory_bytes
            .map(format_bytes)
            .unwrap_or_else(|| "unlimited".to_owned());
        return stdout_line(format_args!(
            "Resolved Flock: {} thread(s), {} memory per node, workers {}..{}",
            spec.threads, mem, spec.min_workers, spec.max_workers
        ));
    }

    stdout_line(format_args!(
        "PROFILE   THREADS   MEMORY   LOCAL MAX WORKERS   DESCRIPTION"
    ))?;
    for p in PROFILES {
        let nodes = max_local_nodes(p.threads, Some(p.memory_bytes), cores, host_mem);
        let workers = if nodes > 0 {
            format!("{}", nodes - 1)
        } else {
            "-".to_owned()
        };
        stdout_line(format_args!(
            "{:<8} {:>7} {:>8}   {:<17}   {}",
            p.name,
            p.threads,
            format_bytes(p.memory_bytes),
            workers,
            p.description
        ))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_counts_whole_nodes_and_uses_both_limits() {
        let small = lookup_profile("small").unwrap();
        assert_eq!(small.threads, 4);
        assert_eq!(small.memory_bytes, 8 * GIB);
        assert_eq!(max_local_nodes(8, Some(32 * GIB), 16, Some(63 * GIB)), 1);
        assert_eq!(max_local_nodes(8, Some(32 * GIB), 7, Some(64 * GIB)), 0);
        assert_eq!(max_local_nodes(8, Some(32 * GIB), 16, None), 2);
        assert_eq!(max_local_nodes(4, None, 16, Some(8 * GIB)), 4);
        assert!(lookup_profile("unknown").is_err());
        assert!(LocalFlockSpec::resolve(None, Some(0), None, 0, 0).is_err());
        assert!(LocalFlockSpec::resolve(None, None, Some(ByteSize(0)), 0, 0).is_err());
        assert!(LocalFlockSpec::resolve(None, Some(1), None, 2, 1).is_err());
    }
}
