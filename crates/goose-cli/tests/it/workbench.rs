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

use std::fs;
use std::path::Path;
use std::process::Command;
use std::process::Output;

use serde_json::Value;
use serde_json::json;

use crate::common::CliFixture;
use crate::common::start_server;

fn goose(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_goose"));
    command
        .current_dir(root)
        .env("HOME", root)
        .env("GOOSE_NO_CONFIG", "true")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_WAREHOUSE")
        .env_remove("GOOSE_ENDPOINT")
        .env_remove("GOOSE_TOKEN");
    command
}

fn run(root: &Path, args: &[&str]) -> Output {
    let output = goose(root).args(args).output().unwrap();
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn report(root: &Path, args: &[&str]) -> Value {
    serde_json::from_slice(&run(root, args).stdout).unwrap()
}

#[test]
fn inspect_files_directories_and_native_tables() {
    let home = CliFixture::new();
    let root = &home.0;
    let data = root.join("data");
    fs::create_dir(&data).unwrap();
    fs::write(data.join("sales.csv"), "id,price\n1,9\n2,11\n").unwrap();
    fs::write(data.join("items.ndjson"), "{\"id\":1}\n{\"id\":2}\n").unwrap();
    fs::write(data.join("team's.json"), "[{\"id\":1},{\"id\":2}]").unwrap();
    fs::write(data.join("ignore.txt"), "ignored").unwrap();
    run(
        root,
        &[
            "sql",
            "-c",
            "COPY (SELECT 1 AS id UNION ALL SELECT 2 AS id) TO './data/ids.parquet' (FORMAT PARQUET)",
        ],
    );
    run(
        root,
        &[
            "sql",
            "store.goose",
            "-c",
            "CREATE TABLE t AS SELECT 42 AS id; CREATE TABLE u AS SELECT 7 AS code",
        ],
    );
    for file in ["sales.csv", "items.ndjson", "team's.json", "ids.parquet"] {
        let target = format!("data/{file}");
        let data = report(
            root,
            &["inspect", &target, "--sample", "1", "--format", "agent"],
        );
        assert_eq!(data["row_count"], 2, "{data}");
        let entry = &data["relations"][0];
        assert_eq!(entry["rows"].as_array().unwrap().len(), 1);
        assert_eq!(entry["truncated"], true);
        assert_eq!(entry["schema"][0]["name"], "id");
        assert!(entry["schema"][0]["data_type"].is_string());
    }
    let dir = report(
        root,
        &["inspect", "data", "--format", "json", "--sample", "0"],
    );
    assert_eq!(dir["row_count"], 8);
    let entries = dir["relations"].as_array().unwrap();
    assert_eq!(entries.len(), 4);
    assert!(entries.iter().all(|r| r["rows"] == json!([])));
    let db = report(root, &["inspect", "store.goose", "--format", "json"]);
    assert_eq!(db["row_count"], 2);
    assert_eq!(db["relations"].as_array().unwrap().len(), 2);
    let text = run(root, &["inspect", "data/sales.csv"]);
    assert!(String::from_utf8(text.stdout).unwrap().contains("price"));
}

#[test]
fn inspect_workspace_measures_all_rows_independently_of_preview() {
    let home = CliFixture::new();
    let root = &home.0;
    fs::write(root.join("Goosefile.toml"), "[views.metrics]\nsql='SELECT 4 AS k UNION ALL SELECT NULL AS k UNION ALL SELECT 9 AS k UNION ALL SELECT NULL AS k'").unwrap();
    let doc = report(
        root,
        &["inspect", "metrics", "--sample", "1", "--format", "json"],
    );
    let field = &doc["relations"][0]["schema"][0];
    assert_eq!(doc["row_count"], 4);
    assert_eq!(field["min"], 4);
    assert_eq!(field["max"], 9);
    assert_eq!(field["null_count"], 2);
    assert_eq!(field["null_fraction"], 0.5);
    for target in [
        "absent",
        "metrics; SELECT 1",
        "missing.parquet",
        "*.parquet",
        "https://example.invalid/data.csv",
    ] {
        assert!(
            !goose(root)
                .args(["inspect", target])
                .output()
                .unwrap()
                .status
                .success()
        );
    }
}

#[test]
fn agent_preview_is_bounded_and_evidence_contains_the_full_result() {
    let home = CliFixture::new();
    let root = &home.0;
    let sql = "SELECT i AS n FROM generate_series(1, 105) s(i) ORDER BY i";
    let output = run(
        root,
        &[
            "sql",
            "--format",
            "agent",
            "--evidence-out",
            "proof",
            "-c",
            sql,
        ],
    );
    let text = String::from_utf8(output.stdout).unwrap();
    assert_eq!(text.lines().count(), 1);
    let object: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(object["version"], 1);
    assert_eq!(object["schema"][0]["name"], "n");
    assert_eq!(object["row_count"], 105);
    assert_eq!(object["returned_rows"], 100);
    assert_eq!(object["truncated"], true);
    assert_eq!(object["rows"][99], json!([100]));
    assert!(object["summary"]["wall_ms"].is_number());
    let proof = root.join("proof");
    assert_eq!(
        fs::read_to_string(proof.join("query.sql")).unwrap().trim(),
        sql
    );
    let meta: Value =
        serde_json::from_slice(&fs::read(proof.join("metadata.json")).unwrap()).unwrap();
    assert_eq!(meta["schema"], object["schema"]);
    assert_eq!(meta["returned_rows"], 105);
    assert_eq!(meta["truncated"], false);
    let rows = fs::read_to_string(proof.join("rows.jsonl")).unwrap();
    assert_eq!(rows.lines().count(), 105);
    assert_eq!(rows.lines().last(), Some("[105]"));
    assert!(
        !goose(root)
            .args(["sql", "--evidence-out", "proof", "-c", "SELECT 77"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert_eq!(fs::read_to_string(proof.join("rows.jsonl")).unwrap(), rows);
    let empty = report(
        root,
        &["--format", "agent", "-c", "SELECT 1 AS n WHERE false"],
    );
    assert_eq!(empty["rows"], json!([]));
    assert_eq!(empty["truncated"], false);
}

#[test]
fn evidence_rejects_sensitive_or_invalid_input_without_partial_files() {
    let home = CliFixture::new();
    let root = &home.0;
    fs::write(
        root.join("input.csv"),
        "label\nordinary\nBearer example-canary\n",
    )
    .unwrap();
    for sql in [
        "SELECT 1; SELECT 2",
        "CREATE VIEW temp_view AS SELECT 1",
        "SELECT * FROM absent_source",
        "SELECT 'example-canary' AS password",
        "SELECT * FROM read_csv('./input.csv')",
    ] {
        let out = goose(root)
            .args(["sql", "--evidence-out", "proof", "-c", sql])
            .output()
            .unwrap();
        assert!(!out.status.success(), "{sql}");
        assert!(!String::from_utf8_lossy(&out.stderr).contains("example-canary"));
        assert!(out.stdout.is_empty());
        assert!(!root.join("proof").exists());
        assert!(!fs::read_dir(root).unwrap().flatten().any(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with(".goose-evidence-")
        }));
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(root, root.join("alias")).unwrap();
        assert!(
            !goose(root)
                .args(["sql", "--evidence-out", "alias/proof", "-c", "SELECT 1"])
                .output()
                .unwrap()
                .status
                .success()
        );
        assert!(!root.join("proof").exists());
    }
}

#[test]
fn remote_agent_evidence_omits_connection_configuration() {
    let home = CliFixture::new();
    let root = &home.0;
    let (_server, endpoint) = start_server(goose(root), &["--token", "fixture-only"]);
    let result = report(
        root,
        &[
            "sql",
            "--endpoint",
            &endpoint,
            "--token",
            "fixture-only",
            "--format",
            "agent",
            "--evidence-out",
            "proof",
            "-c",
            "SELECT 42 AS answer",
        ],
    );
    assert_eq!(result["rows"], json!([[42]]));
    for entry in fs::read_dir(root.join("proof")).unwrap() {
        let text = fs::read_to_string(entry.unwrap().path()).unwrap();
        assert!(!text.contains("fixture-only"));
        assert!(!text.contains(&endpoint));
    }
}

#[test]
fn agent_bounds_long_values_scan_rows_and_escapes_special_paths() {
    let home = CliFixture::new();
    let root = &home.0;
    let long_text = "x".repeat(2048);
    let quoted_file = root.join("my 'data'.csv");
    fs::write(&quoted_file, format!("id,payload\n1,{long_text}\n")).unwrap();

    // Inspect handles spaces + single quotes in file path and bounds long cells/min/max in agent
    // mode.
    let inspected = report(
        root,
        &[
            "inspect",
            "my 'data'.csv",
            "--format",
            "agent",
            "--sample",
            "5",
        ],
    );
    let rel = &inspected["relations"][0];
    assert_eq!(rel["row_count"], 1);
    assert_eq!(rel["stats_truncated"], false);
    assert_eq!(rel["truncated"], true);
    let cell = rel["rows"][0][1].as_str().unwrap();
    assert!(cell.contains("...[truncated, 2048 chars]"), "{cell}");
    assert!(cell.len() < 600, "{cell}");
    let min_val = rel["schema"][1]["min"].as_str().unwrap();
    assert!(min_val.contains("...[truncated, 2048 chars]"), "{min_val}");

    // Inspect scan cap bounds large tables cleanly and marks stats_truncated.
    fs::write(
        root.join("Goosefile.toml"),
        "[views.many]\nsql='SELECT i AS n FROM generate_series(1, 25) s(i)'\n",
    )
    .unwrap();
    let capped = report(
        root,
        &[
            "inspect",
            "many",
            "--format",
            "agent",
            "--max-scan-rows",
            "10",
            "--sample",
            "2",
        ],
    );
    let capped_rel = &capped["relations"][0];
    assert_eq!(capped_rel["row_count"], 10);
    assert_eq!(capped_rel["stats_truncated"], true);
    assert_eq!(capped_rel["truncated"], true);

    // SQL --format agent truncates long values while --evidence-out preserves full untruncated
    // rows.
    let sql_out = report(
        root,
        &[
            "sql",
            "--format",
            "agent",
            "--evidence-out",
            "long_proof",
            "-c",
            "SELECT repeat('a', 2048) AS blob",
        ],
    );
    assert_eq!(sql_out["truncated"], true);
    let blob_preview = sql_out["rows"][0][0].as_str().unwrap();
    assert!(
        blob_preview.contains("...[truncated, 2048 chars]"),
        "{blob_preview}"
    );
    let evidence_rows = fs::read_to_string(root.join("long_proof/rows.jsonl")).unwrap();
    assert!(evidence_rows.contains(&"a".repeat(2048)));
}
