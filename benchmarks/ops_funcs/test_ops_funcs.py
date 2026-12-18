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

"""Unit tests for the ops-funcs case catalog, result checks and receipt schema.

Run with: python3 -m unittest benchmarks/ops_funcs/test_ops_funcs.py
"""

from __future__ import annotations

import copy
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from cases import ALL_CASES, FUNCTIONS, OPERATORS  # noqa: E402
from run import CaseError, check_result, parse_args, run_once, select_cases, values_match  # noqa: E402
from schema import CASE_KEYS, build_receipt, compute_throughput, validate_receipt  # noqa: E402

CATEGORIES = {
    "operator": {"Scan & Filter", "HashJoin", "CrossJoin", "SetOps", "Aggregate", "Sort & TopN", "Window"},
    "function": {"String", "Regex", "Date/Time", "JSON", "Cast & Math", "Aggregate", "Window"},
}

META = {
    "git_sha": "0123abcd",
    "date_utc": "2026-01-01T00:00:00Z",
    "hardware": "16 vCPU x86_64 Linux",
    "threads": 16,
    "build_profile": "release",
    "warmup_runs": 1,
    "measured_runs": 3,
}


def _record(case, status="ok", median=10.0):
    mrows, mbps = compute_throughput(case.rows, case.bytes, median)
    return {
        "id": case.id,
        "kind": case.kind,
        "category": case.category,
        "name": case.name,
        "sql": case.sql,
        "rows_processed": case.rows,
        "bytes_scanned": case.bytes,
        "median_ms": median if status == "ok" else 0.0,
        "min_ms": median - 1.0 if status == "ok" else 0.0,
        "max_ms": median + 1.0 if status == "ok" else 0.0,
        "throughput_mrows_per_sec": mrows if status == "ok" else 0.0,
        "throughput_mb_per_sec": mbps if status == "ok" else 0.0,
        "peak_rss_mib": 100.0,
        "cpu_avg_cores": 8.0,
        "status": status,
        "notes": case.notes,
    }


class CatalogTest(unittest.TestCase):
    def test_ids_unique_and_prefixed(self):
        ids = [c.id for c in ALL_CASES]
        self.assertEqual(len(ids), len(set(ids)))
        for case in OPERATORS:
            self.assertTrue(case.id.startswith("op-"), case.id)
            self.assertEqual(case.kind, "operator")
        for case in FUNCTIONS:
            self.assertTrue(case.id.startswith("fn-"), case.id)
            self.assertEqual(case.kind, "function")

    def test_categories_are_known(self):
        for case in ALL_CASES:
            self.assertIn(case.category, CATEGORIES[case.kind], case.id)

    def test_every_category_is_covered(self):
        for kind, cats in CATEGORIES.items():
            covered = {c.category for c in ALL_CASES if c.kind == kind}
            self.assertEqual(covered, cats, kind)

    def test_cases_are_self_contained_and_pinned(self):
        for case in ALL_CASES:
            self.assertIn("generate_series", case.sql, case.id)
            self.assertNotIn("read_parquet", case.sql.lower(), case.id)
            self.assertGreater(case.rows, 0, case.id)
            self.assertTrue(case.expected and all(case.expected), case.id)

    def test_suite_size(self):
        self.assertGreaterEqual(len(OPERATORS), 15)
        self.assertGreaterEqual(len(FUNCTIONS), 18)


class ResultCheckTest(unittest.TestCase):
    def test_integer_pin_stays_exact_for_float_output(self):
        pin = 5000000050000000
        self.assertTrue(values_match(float(pin), pin, None))
        self.assertFalse(values_match(float(pin + 1), pin, None))

    @unittest.skipIf(sys.platform == "win32", "requires a POSIX executable")
    def test_large_diagnostic_preserves_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            exe = Path(tmp) / "goose"
            exe.write_text("#!/bin/sh\necho diagnostic >&2\nhead -c 2097152 /dev/zero >&2\nexit 7\n")
            exe.chmod(0o700)
            with self.assertRaisesRegex(CaseError, "exit code 7: diagnostic"):
                run_once(str(exe), ALL_CASES[0], 1, 2)


    def test_exact_integers(self):
        self.assertTrue(values_match(10, 10, None))
        self.assertFalse(values_match(11, 10, None))

    def test_float_tolerance(self):
        self.assertTrue(values_match(1e12 + 1e-1, 1e12, None))
        self.assertFalse(values_match(1e12 + 1e4, 1e12, None))
        self.assertTrue(values_match(7525890428, 7525890428.0, None))

    def test_approx(self):
        self.assertTrue(values_match(10_150_000, 10_000_000, 0.02))
        self.assertFalse(values_match(10_300_000, 10_000_000, 0.02))

    def test_strings_and_bools(self):
        self.assertTrue(values_match("1.00", "1.00", None))
        self.assertFalse(values_match("1.0", "1.00", None))
        self.assertFalse(values_match(True, 1, None))

    def test_shape_mismatch_fails(self):
        case = OPERATORS[0]
        with self.assertRaises(CaseError):
            check_result(case, [])
        with self.assertRaises(CaseError):
            check_result(case, [[1, 2]])
        with self.assertRaises(CaseError):
            check_result(case, None)
        check_result(case, copy.deepcopy(case.expected))


class SelectionTest(unittest.TestCase):
    def test_kind_and_filter(self):
        args = parse_args(["--kind", "function", "--filter", "regex"])
        picked = select_cases(args)
        self.assertTrue(picked)
        self.assertTrue(all(c.kind == "function" and c.category == "Regex" for c in picked))

    def test_no_filter_selects_everything(self):
        self.assertEqual(len(select_cases(parse_args([]))), len(ALL_CASES))


class SchemaTest(unittest.TestCase):
    def test_full_receipt_is_valid(self):
        receipt = build_receipt(META, [_record(c) for c in ALL_CASES])
        self.assertEqual(validate_receipt(receipt), [])
        self.assertEqual(receipt["summary"]["total_cases"], len(ALL_CASES))
        self.assertEqual(list(receipt["cases"][0].keys()), list(CASE_KEYS))

    def test_failed_case_counts(self):
        records = [_record(c) for c in ALL_CASES[:3]] + [_record(ALL_CASES[3], status="failed")]
        receipt = build_receipt(META, records)
        self.assertEqual(receipt["summary"]["passed"], 3)
        self.assertEqual(receipt["summary"]["failed"], 1)
        self.assertEqual(receipt["summary"]["total_median_ms"], 30.0)

    def test_rejects_tampering(self):
        good = build_receipt(META, [_record(c) for c in ALL_CASES[:2]])
        for mutate in (
            lambda r: r.update(schema_version=2),
            lambda r: r["cases"][0].pop("sql"),
            lambda r: r["cases"][0].update(extra=1),
            lambda r: r["cases"][1].update(id=r["cases"][0]["id"]),
            lambda r: r["cases"][0].update(min_ms=999.0),
            lambda r: r["summary"].update(passed=5),
            lambda r: r["meta"].update(build_profile=""),
        ):
            bad = copy.deepcopy(good)
            mutate(bad)
            self.assertNotEqual(validate_receipt(bad), [])

    def test_throughput(self):
        self.assertEqual(compute_throughput(10_000_000, 80_000_000, 100.0), (100.0, 800.0))
        self.assertEqual(compute_throughput(1, 1, 0.0), (0.0, 0.0))


if __name__ == "__main__":
    unittest.main()
