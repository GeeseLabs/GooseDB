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

import type { JobRecord, SandboxPosture } from "../types";

/**
 * Escape a local path or remote URI as a single-quoted SQL string literal.
 */
export function quoteSqlString(raw: string): string {
  return `'${raw.replaceAll("'", "''")}'`;
}

export function buildLocalFileSelectSql(path: string, limit = 100): string {
  return `SELECT *\nFROM ${quoteSqlString(path)}\nLIMIT ${limit};`;
}

export function buildLocalFileDescribeSql(path: string): string {
  return `DESCRIBE ${quoteSqlString(path)};`;
}

export function buildLocalFileSummarizeSql(path: string): string {
  return `SUMMARIZE SELECT * FROM ${quoteSqlString(path)};`;
}

/**
 * Normalize a pasted local path or object-store URI (strip wrapping quotes/whitespace).
 */
export function normalizeQuickPathInput(raw: string): string | null {
  let trimmed = raw.trim();
  if (
    (trimmed.startsWith("'") && trimmed.endsWith("'")) ||
    (trimmed.startsWith('"') && trimmed.endsWith('"'))
  ) {
    trimmed = trimmed.slice(1, -1).trim();
  }
  return trimmed.length > 0 ? trimmed : null;
}

export function fileKindBadge(kind: string): { label: string; tone: "info" | "accent" | "ok" | "" } {
  switch (kind.toLowerCase()) {
    case "parquet":
      return { label: "PARQUET", tone: "info" };
    case "iceberg":
      return { label: "ICEBERG", tone: "info" };
    case "goose":
      return { label: "GOOSE", tone: "accent" };
    case "csv":
      return { label: "CSV", tone: "ok" };
    case "tsv":
      return { label: "TSV", tone: "ok" };
    case "ndjson":
    case "jsonl":
      return { label: "NDJSON", tone: "" };
    case "json":
      return { label: "JSON", tone: "" };
    default:
      return { label: kind.toUpperCase() || "FILE", tone: "" };
  }
}

export interface ExecutionTelemetrySummary {
  wallMs: number;
  rowsOut: number;
  rowsScanned: number;
  bytesScanned: number;
  memoryLimitBytes: number | null;
  spilledBytes: number;
  resultSpilled: boolean;
  isSpilled: boolean;
  routingLabel: string;
  activeWorkers: number;
}

export function summarizeExecutionTelemetry(
  job: JobRecord | null | undefined,
  sandbox: SandboxPosture | null | undefined,
): ExecutionTelemetrySummary | null {
  if (!job) return null;
  const prog = job.progress;
  const spilledBytes = prog?.spilled_bytes ?? 0;
  const resultSpilled = Boolean(job.result?.spilled);
  const activeWorkers = prog?.active_workers ?? job.needed_workers ?? 0;
  const rawRoute = (job.routing_mode ?? "").trim();
  const routingLabel =
    rawRoute.length > 0
      ? rawRoute
      : activeWorkers > 0
        ? "distributed"
        : "local";
  return {
    wallMs: job.wall_ms ?? 0,
    rowsOut: job.total_rows ?? 0,
    rowsScanned: prog?.rows_scanned ?? 0,
    bytesScanned: job.bytes_scanned ?? prog?.bytes_scanned ?? 0,
    memoryLimitBytes: sandbox?.memory_limit_bytes ?? null,
    spilledBytes,
    resultSpilled,
    isSpilled: spilledBytes > 0 || resultSpilled,
    routingLabel,
    activeWorkers,
  };
}
