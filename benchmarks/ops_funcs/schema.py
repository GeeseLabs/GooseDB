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

"""Frozen JSON Schema v1 builder and validator for the ops-funcs benchmark suite."""

from __future__ import annotations

import math
from typing import Any

SCHEMA_VERSION = 1
SUITE_NAME = "ops-funcs"
VALID_KINDS = ("operator", "function")
VALID_STATUSES = ("ok", "failed")

TOP_LEVEL_KEYS = ("schema_version", "suite", "meta", "summary", "cases")
META_KEYS = (
    "git_sha",
    "date_utc",
    "hardware",
    "threads",
    "build_profile",
    "warmup_runs",
    "measured_runs",
)
SUMMARY_KEYS = ("total_cases", "passed", "failed", "total_median_ms")
CASE_KEYS = (
    "id",
    "kind",
    "category",
    "name",
    "sql",
    "rows_processed",
    "bytes_scanned",
    "median_ms",
    "min_ms",
    "max_ms",
    "throughput_mrows_per_sec",
    "throughput_mb_per_sec",
    "peak_rss_mib",
    "cpu_avg_cores",
    "status",
    "notes",
)


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def compute_throughput(
    rows_processed: int,
    bytes_scanned: int,
    median_ms: float,
) -> tuple[float, float]:
    """Compute `(throughput_mrows_per_sec, throughput_mb_per_sec)` from median latency."""
    if median_ms <= 0.0 or not math.isfinite(median_ms):
        return (0.0, 0.0)
    secs = median_ms / 1000.0
    mrows_per_sec = round((rows_processed / secs) / 1_000_000.0, 2)
    mb_per_sec = round((bytes_scanned / secs) / 1_000_000.0, 2)
    return (mrows_per_sec, mb_per_sec)


def build_receipt(meta: dict[str, Any], cases: list[dict[str, Any]]) -> dict[str, Any]:
    """Build a canonical v1 ops-funcs receipt dict and derive its summary."""
    passed = sum(1 for c in cases if c.get("status") == "ok")
    failed = len(cases) - passed
    total_median_ms = round(
        sum(float(c["median_ms"]) for c in cases if c.get("status") == "ok"),
        2,
    )
    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "suite": SUITE_NAME,
        "meta": {key: meta[key] for key in META_KEYS},
        "summary": {
            "total_cases": len(cases),
            "passed": passed,
            "failed": failed,
            "total_median_ms": total_median_ms,
        },
        "cases": [{key: c[key] for key in CASE_KEYS} for c in cases],
    }
    errors = validate_receipt(receipt)
    if errors:
        raise ValueError("Generated receipt failed validation: " + "; ".join(errors))
    return receipt


def validate_receipt(data: Any) -> list[str]:
    """Validate a receipt dict against frozen ops-funcs Schema v1.

    Returns a list of human-readable error strings (empty if valid).
    """
    errors: list[str] = []
    if not isinstance(data, dict):
        return ["top-level value must be a JSON object"]

    for key in TOP_LEVEL_KEYS:
        if key not in data:
            errors.append(f"missing top-level key '{key}'")
    extra_top = sorted(set(data.keys()) - set(TOP_LEVEL_KEYS))
    if extra_top:
        errors.append(f"unexpected top-level keys: {extra_top}")
    if errors:
        return errors

    if not _is_int(data["schema_version"]) or data["schema_version"] != SCHEMA_VERSION:
        errors.append(f"schema_version must be {SCHEMA_VERSION}")
    if data["suite"] != SUITE_NAME:
        errors.append(f"suite must be '{SUITE_NAME}'")

    # Validate meta
    meta = data["meta"]
    if not isinstance(meta, dict):
        errors.append("meta must be an object")
    else:
        for key in META_KEYS:
            if key not in meta:
                errors.append(f"missing meta.{key}")
        extra_meta = sorted(set(meta.keys()) - set(META_KEYS))
        if extra_meta:
            errors.append(f"unexpected meta keys: {extra_meta}")
        if not errors:
            for str_key in ("git_sha", "date_utc", "hardware", "build_profile"):
                if not isinstance(meta[str_key], str) or not meta[str_key].strip():
                    errors.append(f"meta.{str_key} must be a non-empty string")
            if not _is_int(meta["threads"]) or meta["threads"] < 1:
                errors.append("meta.threads must be an integer >= 1")
            if not _is_int(meta["warmup_runs"]) or meta["warmup_runs"] < 0:
                errors.append("meta.warmup_runs must be an integer >= 0")
            if not _is_int(meta["measured_runs"]) or meta["measured_runs"] < 1:
                errors.append("meta.measured_runs must be an integer >= 1")

    # Validate cases
    cases = data["cases"]
    seen_ids: set[str] = set()
    ok_count = 0
    fail_count = 0
    ok_median_sum = 0.0
    if not isinstance(cases, list):
        errors.append("cases must be an array")
    else:
        for idx, case in enumerate(cases):
            prefix = f"cases[{idx}]"
            if not isinstance(case, dict):
                errors.append(f"{prefix} must be an object")
                continue
            missing = [k for k in CASE_KEYS if k not in case]
            if missing:
                errors.append(f"{prefix} missing keys: {missing}")
                continue
            extra = sorted(set(case.keys()) - set(CASE_KEYS))
            if extra:
                errors.append(f"{prefix} unexpected keys: {extra}")

            cid = case["id"]
            if not isinstance(cid, str) or not cid.strip():
                errors.append(f"{prefix}.id must be a non-empty string")
            elif cid in seen_ids:
                errors.append(f"{prefix}.id duplicate '{cid}'")
            else:
                seen_ids.add(cid)

            if case["kind"] not in VALID_KINDS:
                errors.append(f"{prefix}.kind must be one of {VALID_KINDS}")
            for str_key in ("category", "name", "sql"):
                if not isinstance(case[str_key], str) or not case[str_key].strip():
                    errors.append(f"{prefix}.{str_key} must be a non-empty string")
            if not isinstance(case["notes"], str):
                errors.append(f"{prefix}.notes must be a string")

            if not _is_int(case["rows_processed"]) or case["rows_processed"] <= 0:
                errors.append(f"{prefix}.rows_processed must be a positive integer")
            if not _is_int(case["bytes_scanned"]) or case["bytes_scanned"] <= 0:
                errors.append(f"{prefix}.bytes_scanned must be a positive integer")

            for num_key in (
                "median_ms",
                "min_ms",
                "max_ms",
                "throughput_mrows_per_sec",
                "throughput_mb_per_sec",
                "peak_rss_mib",
                "cpu_avg_cores",
            ):
                if not _is_finite_number(case[num_key]) or float(case[num_key]) < 0.0:
                    errors.append(f"{prefix}.{num_key} must be a finite number >= 0")

            status = case["status"]
            if status not in VALID_STATUSES:
                errors.append(f"{prefix}.status must be one of {VALID_STATUSES}")
            elif status == "ok":
                ok_count += 1
                if _is_finite_number(case["median_ms"]) and _is_finite_number(case["min_ms"]) and _is_finite_number(case["max_ms"]):
                    med = float(case["median_ms"])
                    lo = float(case["min_ms"])
                    hi = float(case["max_ms"])
                    if med <= 0.0:
                        errors.append(f"{prefix}.median_ms must be > 0 for status='ok'")
                    if lo > med or med > hi:
                        errors.append(f"{prefix} latency ordering violated: min={lo}, median={med}, max={hi}")
                    ok_median_sum += med
            else:
                fail_count += 1

    # Validate summary consistency
    summary = data["summary"]
    if not isinstance(summary, dict):
        errors.append("summary must be an object")
    else:
        for key in SUMMARY_KEYS:
            if key not in summary:
                errors.append(f"missing summary.{key}")
        extra_sum = sorted(set(summary.keys()) - set(SUMMARY_KEYS))
        if extra_sum:
            errors.append(f"unexpected summary keys: {extra_sum}")
        if not any(e.startswith("missing summary.") for e in errors):
            if not _is_int(summary["total_cases"]) or (
                isinstance(cases, list) and summary["total_cases"] != len(cases)
            ):
                errors.append("summary.total_cases must match len(cases)")
            if not _is_int(summary["passed"]) or summary["passed"] != ok_count:
                errors.append("summary.passed must match count of status='ok' cases")
            if not _is_int(summary["failed"]) or summary["failed"] != fail_count:
                errors.append("summary.failed must match count of status!='ok' cases")
            if not _is_finite_number(summary["total_median_ms"]) or float(summary["total_median_ms"]) < 0.0:
                errors.append("summary.total_median_ms must be a finite number >= 0")
            elif abs(float(summary["total_median_ms"]) - round(ok_median_sum, 2)) > 0.1:
                errors.append(
                    f"summary.total_median_ms ({summary['total_median_ms']}) disagrees with sum of ok case medians ({round(ok_median_sum, 2)})"
                )

    return errors
