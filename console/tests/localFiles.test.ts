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

import assert from "node:assert/strict";
import test from "node:test";
import {
  buildLocalFileDescribeSql,
  buildLocalFileSelectSql,
  buildLocalFileSummarizeSql,
  fileKindBadge,
  normalizeQuickPathInput,
  quoteSqlString,
  summarizeExecutionTelemetry,
} from "../src/lib/localFiles.ts";
import type { JobRecord, SandboxPosture } from "../src/types.ts";

test("SQL string quoting escapes single quotes safely for local paths and URIs", () => {
  assert.equal(quoteSqlString("/tmp/data/orders.parquet"), "'/tmp/data/orders.parquet'");
  assert.equal(quoteSqlString("/tmp/o'brien/sales.csv"), "'/tmp/o''brien/sales.csv'");
  assert.equal(
    buildLocalFileSelectSql("/tmp/o'brien/sales.csv"),
    "SELECT *\nFROM '/tmp/o''brien/sales.csv'\nLIMIT 100;",
  );
  assert.equal(buildLocalFileDescribeSql("/tmp/sales.parquet"), "DESCRIBE '/tmp/sales.parquet';");
  assert.equal(
    buildLocalFileSummarizeSql("/tmp/sales.parquet"),
    "SUMMARIZE SELECT * FROM '/tmp/sales.parquet';",
  );
});

test("normalizeQuickPathInput trims whitespace and optional surrounding quotes", () => {
  assert.equal(normalizeQuickPathInput("  './data/events.parquet'  "), "./data/events.parquet");
  assert.equal(normalizeQuickPathInput(' "s3://bucket/lake/t.parquet" '), "s3://bucket/lake/t.parquet");
  assert.equal(normalizeQuickPathInput("   "), null);
});

test("fileKindBadge maps supported formats to crisp labels and tones", () => {
  assert.deepEqual(fileKindBadge("parquet"), { label: "PARQUET", tone: "info" });
  assert.deepEqual(fileKindBadge("iceberg"), { label: "ICEBERG", tone: "info" });
  assert.deepEqual(fileKindBadge("goose"), { label: "GOOSE", tone: "accent" });
  assert.deepEqual(fileKindBadge("csv"), { label: "CSV", tone: "ok" });
  assert.deepEqual(fileKindBadge("ndjson"), { label: "NDJSON", tone: "" });
});

test("summarizeExecutionTelemetry reports in-memory local execution vs spilled/distributed runs", () => {
  const baseSandbox: SandboxPosture = {
    local_path_confinement: true,
    auth_required: false,
    read_only: false,
    memory_limit_bytes: 2 * 1024 * 1024 * 1024,
    default_max_scan_bytes: null,
    default_timeout_ms: null,
    scratch_enabled: true,
    job_store_tier: "memory",
    object_cache_enabled: false,
    max_cell_input_rows: 1000,
    max_cell_input_bytes: 1024 * 1024,
    notebooks_enabled: false,
  };

  const localJob = {
    job_id: "j1",
    sql: "SELECT 1",
    state: "SUCCEEDED",
    routing_mode: "local",
    wall_ms: 14,
    total_rows: 100,
    bytes_scanned: 4096,
    pruned_row_groups: 0,
    pruned_files: 0,
    schema: [],
    coordinator_id: "c1",
    progress: {
      current_stage: 1,
      total_stages: 1,
      splits_done: 1,
      splits_total: 1,
      rows_scanned: 100,
      bytes_scanned: 4096,
      estimated_scan_bytes: 4096,
      spilled_bytes: 0,
      active_workers: 0,
    },
  } as JobRecord;

  const localSummary = summarizeExecutionTelemetry(localJob, baseSandbox);
  assert.ok(localSummary);
  assert.equal(localSummary.isSpilled, false);
  assert.equal(localSummary.routingLabel, "local");
  assert.equal(localSummary.memoryLimitBytes, 2 * 1024 * 1024 * 1024);

  const spilledDistributedJob = {
    ...localJob,
    routing_mode: "distributed",
    progress: {
      ...localJob.progress!,
      spilled_bytes: 64 * 1024 * 1024,
      active_workers: 3,
    },
  } as JobRecord;

  const distSummary = summarizeExecutionTelemetry(spilledDistributedJob, baseSandbox);
  assert.ok(distSummary);
  assert.equal(distSummary.isSpilled, true);
  assert.equal(distSummary.spilledBytes, 64 * 1024 * 1024);
  assert.equal(distSummary.activeWorkers, 3);
  assert.equal(distSummary.routingLabel, "distributed");
});
