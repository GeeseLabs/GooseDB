#!/usr/bin/env bash
# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Measures each specialized execution path on TPC-H. Runs every query once with all
# paths enabled, then reruns the queries that selected a path with only that path
# disabled, and prints a Markdown table of median times. See docs/fast-paths.md.
#
# Usage: scripts/bench-fast-paths.sh [SF] [QUERIES] [ITERATIONS] [PATHS] [THREADS]
#   SF          TPC-H scale factor (default 0.1)
#   QUERIES     comma-separated query names such as Q03,Q18 (default: all 22)
#   ITERATIONS  timed runs per query and configuration (default 5)
#   PATHS       comma-separated fast path ids, or "all" (default all)
#   THREADS     execution drivers (default: available parallelism)
#
# Set GOOSE_FAST_PATH_DATA to reuse a dataset directory.
set -euo pipefail

sf="${1:-0.1}"
queries="${2:-}"
iterations="${3:-5}"
paths="${4:-all}"
threads="${5:-}"

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
data="${GOOSE_FAST_PATH_DATA:-$root/target/fast-paths/tpch-sf$sf}"
cd "$root"
if [[ ! -d "$data" ]]; then
  mkdir -p "$(dirname "$data")"
  cargo x tpchgen --sf "$sf" --out "$data"
fi
manifest="$data.suite.json"
python3 scripts/bench/tpch_suite.py "$data" --out "$manifest"

args=(--query-suite "$manifest" --warmup 1 --iterations "$iterations" --fast-path-matrix "$paths")
if [[ -n "$queries" ]]; then
  args+=(--filter "$queries")
fi
if [[ -n "$threads" ]]; then
  args+=(--threads "$threads")
fi
cargo x bench "${args[@]}"
