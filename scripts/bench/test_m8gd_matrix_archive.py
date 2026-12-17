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

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from m8gd_matrix_archive import (
    build_matrix_run,
    classify_changed_files,
    is_perf_relevant_path,
    write_index,
)


class M8gdMatrixArchiveTest(unittest.TestCase):
    def test_perf_diff_gate_skips_docs_and_cli_only(self) -> None:
        res = classify_changed_files([
            "docs/guide/quickstart.md",
            "README.md",
            "crates/goose-cli/src/main.rs",
            "crates/goose-exec/tests/it/hash_agg_edge_cases.rs",
        ])
        self.assertFalse(res["should_run"])
        self.assertEqual(res["recommended_tiers"], [])
        self.assertEqual(res["changed_perf_files"], [])

    def test_perf_diff_gate_triggers_sf100_and_sf1000_tiers(self) -> None:
        self.assertTrue(is_perf_relevant_path("crates/goose-exec/src/hash_join.rs"))
        self.assertTrue(is_perf_relevant_path("Cargo.lock"))
        res_types = classify_changed_files(["crates/goose-types/src/lib.rs"])
        self.assertTrue(res_types["should_run"])
        self.assertEqual(res_types["recommended_tiers"], ["sf100-m8gd4xl"])

        res_exec = classify_changed_files(["crates/goose-exec/src/agg.rs"])
        self.assertEqual(res_exec["recommended_tiers"], ["sf100-m8gd4xl", "sf1000-m8gd8xl"])

        res_dist = classify_changed_files(["crates/goose-dist/src/shuffle.rs"])
        self.assertEqual(
            res_dist["recommended_tiers"],
            ["sf100-m8gd4xl", "sf1000-m8gd8xl", "sf1000-dist-4xm8gd4xl"],
        )

    def test_import_ab_handles_duckdb_oom_and_builds_index(self) -> None:
        sample = {
            "scale_factor": 1000,
            "suite": "tpcds",
            "instance_type": "m8gd.8xlarge",
            "cand_sha": "6dc51755",
            "base_sha": "7c23f2f1",
            "duckdb_version": "2.0.1",
            "threads": 32,
            "memory_gib": 112,
            "pairs_per_query": 1,
            "dataset_manifest": {"total_gib": 242.8, "compression": "ZSTD", "row_group_size": 122880},
            "queries": {
                "DS72": {
                    "trials": [
                        {
                            "cand": {
                                "status": "ok",
                                "wall_s": 2.0,
                                "peak_rss_bytes": 16 * 1024**3,
                                "spill_bytes": 0,
                                "verified": True,
                            },
                            "base": {
                                "status": "ok",
                                "wall_s": 2.2,
                                "peak_rss_bytes": 17 * 1024**3,
                                "spill_bytes": 0,
                                "verified": True,
                            },
                            "duck": {
                                "status": "ok",
                                "wall_s": 80.0,
                                "peak_rss_bytes": 113 * 1024**3,
                                "spill_bytes": 55 * 1024**3,
                                "verified": True,
                            },
                        }
                    ]
                },
                "DS78": {
                    "trials": [
                        {
                            "cand": {
                                "status": "ok",
                                "wall_s": 15.3,
                                "peak_rss_bytes": 45 * 1024**3,
                                "spill_bytes": 0,
                                "verified": False,
                            },
                            "base": {
                                "status": "ok",
                                "wall_s": 15.6,
                                "peak_rss_bytes": 44 * 1024**3,
                                "spill_bytes": 0,
                                "verified": False,
                            },
                            "duck": {
                                "status": "error",
                                "error": "OutOfMemoryException: Out of Memory Error (112.0 GiB/112.0 GiB used)",
                            },
                        }
                    ]
                },
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            raw_path = tmp_dir / "tpcds.json"
            raw_path.write_text(json.dumps(sample), encoding="utf-8")
            run = build_matrix_run(
                [raw_path],
                run_id="sf1000-m8gd8xl-6dc51755",
                run_date="2026-12-17",
            )
            s = run["summary"]["all"]
            self.assertEqual(s["total_queries"], 2)
            self.assertEqual(s["common_queries"], 1)
            self.assertEqual(s["duck_failed"], ["DS78"])
            self.assertEqual(s["goose_wins"], 2)
            self.assertEqual(s["speedup_vs_duck"], 40.0)
            self.assertLess(s["delta_vs_base_pct"], 0.0)

            mat_dir = tmp_dir / "m8gd-history"
            mat_dir.mkdir()
            (mat_dir / "sf1000-m8gd8xl-6dc51755.json").write_text(json.dumps(run), encoding="utf-8")
            idx = write_index(mat_dir)
            self.assertEqual(len(idx["runs"]), 1)
            self.assertEqual(idx["runs"][0]["duck_failed"], ["DS78"])


if __name__ == "__main__":
    unittest.main()
