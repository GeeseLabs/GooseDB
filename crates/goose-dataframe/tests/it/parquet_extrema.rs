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

//! Ungrouped MIN/MAX over Parquet answered from footer statistics.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionProfile;
use goose_exec::ExecutionProfileNode;
use goose_io::BoxFuture;
use goose_io::IoError;
use goose_io::LocalFileStore;
use goose_io::LocalPathPolicy;
use goose_io::ObjectStore;
use goose_io::ObjectStoreScanOptions;
use goose_io::ParquetTableSource;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_value::ScalarValue;

use crate::parquet_fixture::collect_rows;
use crate::parquet_fixture::make_batch;
use crate::parquet_fixture::run_sql_with_profile;
use crate::parquet_fixture::write_parquet_file;
use crate::test_dir::TestDir;

const FILES: i64 = 3;
const ROWS_PER_FILE: i64 = 4_000;
const ROW_GROUP_ROWS: usize = 1_000;

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("seq", DataType::Int64, true),
        Field::new("day", DataType::Date32, true),
        Field::new("ts", DataType::TimestampMicros, true),
        Field::new("late", DataType::Int64, true),
        Field::new("blank", DataType::Int64, true),
        Field::new("ratio", DataType::Float64, true),
    ])
}

/// Several files of several row groups. `seq` reaches both signed extremes, `late`
/// has values only in the last file, `blank` is always NULL and `ratio` holds NaN.
fn write_logs(dir: &TestDir) -> Vec<PathBuf> {
    let schema = schema();
    (0..FILES)
        .map(|file| {
            let ids = (0..ROWS_PER_FILE).map(|i| file * ROWS_PER_FILE + i);
            let seq = ids
                .clone()
                .map(|id| match id {
                    7 => ScalarValue::Int64(i64::MIN),
                    9_000 => ScalarValue::Int64(i64::MAX),
                    id if id % 11 == 0 => ScalarValue::Null(DataType::Int64),
                    id => ScalarValue::Int64(id),
                })
                .collect::<Vec<_>>();
            let day = ids
                .clone()
                .map(|id| ScalarValue::Date32(i32::try_from(id).unwrap() - 6_000))
                .collect::<Vec<_>>();
            let ts = ids
                .clone()
                .map(|id| ScalarValue::TimestampMicros(id * 1_000_000))
                .collect::<Vec<_>>();
            let late = ids
                .clone()
                .map(|id| {
                    if file == FILES - 1 && id % 2 == 0 {
                        ScalarValue::Int64(-id)
                    } else {
                        ScalarValue::Null(DataType::Int64)
                    }
                })
                .collect::<Vec<_>>();
            let blank = vec![ScalarValue::Null(DataType::Int64); ROWS_PER_FILE as usize];
            let ratio = ids
                .map(|id| ScalarValue::Float64(if id == 5 { f64::NAN } else { id as f64 }))
                .collect::<Vec<_>>();
            let batch = make_batch(&schema, [seq, day, ts, late, blank, ratio]);
            let path = dir.path().join(format!("logs-{file}.parquet"));
            write_parquet_file(&path, &schema, ROW_GROUP_ROWS, &[batch]);
            path
        })
        .collect()
}

fn session(dir: &TestDir) -> SessionContext {
    let mut ctx = SessionContext::new();
    ctx.register_parquet("logs", write_logs(dir)).unwrap();
    let empty = dir.path().join("empty.parquet");
    write_parquet_file(&empty, &schema(), ROW_GROUP_ROWS, &[]);
    ctx.register_parquet("empty", vec![empty]).unwrap();
    ctx
}

fn collect_witnesses<'a>(node: &'a ExecutionProfileNode, out: &mut Vec<&'a ExecutionProfileNode>) {
    if node.operator.contains("[extrema from metadata]") {
        out.push(node);
    }
    for child in &node.children {
        collect_witnesses(child, out);
    }
}

fn witnesses(profile: &ExecutionProfile) -> usize {
    let mut out = Vec::new();
    collect_witnesses(profile.root.as_ref().unwrap(), &mut out);
    out.len()
}

fn bytes_scanned(profile: &ExecutionProfile) -> u64 {
    profile
        .root
        .as_ref()
        .unwrap()
        .sum_metric(|n| n.metrics.bytes_scanned)
}

fn query(ctx: &SessionContext, sql: &str) -> (Vec<Vec<ScalarValue>>, ExecutionProfile) {
    let (batches, profile) = run_sql_with_profile(ctx, sql).unwrap();
    (collect_rows(&batches), profile)
}

#[test]
fn parquet_min_max_reads_no_data_page() {
    let dir = TestDir::new("parquet-extrema");
    let ctx = session(&dir);
    let (rows, profile) = query(
        &ctx,
        "SELECT min(seq), max(seq), min(day), max(day), max(ts), min(late), max(late), \
         min(blank), max(blank) FROM logs",
    );
    let last = FILES * ROWS_PER_FILE - 1;
    assert_eq!(
        rows,
        [vec![
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Date32(-6_000),
            ScalarValue::Date32(i32::try_from(last).unwrap() - 6_000),
            ScalarValue::TimestampMicros(last * 1_000_000),
            ScalarValue::Int64(-(last - 1)),
            ScalarValue::Int64(-(FILES - 1) * ROWS_PER_FILE),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
        ]]
    );
    assert_eq!(witnesses(&profile), 1);
    assert_eq!(bytes_scanned(&profile), 0);

    let (rows, profile) = query(&ctx, "SELECT min(seq), max(seq) FROM empty");
    assert_eq!(rows, [vec![ScalarValue::Null(DataType::Int64); 2]]);
    assert_eq!(witnesses(&profile), 1);
    assert_eq!(bytes_scanned(&profile), 0);
}

#[test]
fn parquet_scalar_subquery_max_reads_no_data_page_for_the_subquery() {
    let dir = TestDir::new("parquet-extrema-dmax");
    let ctx = session(&dir);
    let (rows, profile) = query(
        &ctx,
        "SELECT seq, day FROM logs WHERE seq = (SELECT max(seq) FROM logs)",
    );
    assert_eq!(
        rows,
        [vec![
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Date32(3_000)
        ]]
    );
    assert_eq!(witnesses(&profile), 1);
}

#[test]
fn parquet_min_max_scans_without_a_complete_proof() {
    let dir = TestDir::new("parquet-extrema-fallback");
    let ctx = session(&dir);
    for (sql, expected) in [
        (
            "SELECT max(seq) FROM logs WHERE seq < 100",
            ScalarValue::Int64(98),
        ),
        (
            "SELECT max(seq) FILTER (WHERE seq < 100) FROM logs",
            ScalarValue::Int64(98),
        ),
        (
            "SELECT max(DISTINCT day) FROM logs",
            ScalarValue::Date32(i32::try_from(FILES * ROWS_PER_FILE).unwrap() - 6_001),
        ),
        ("SELECT min(ratio) FROM logs", ScalarValue::Float64(0.0)),
    ] {
        let (rows, profile) = query(&ctx, sql);
        assert_eq!(rows, [vec![expected]], "{sql}");
        assert_eq!(witnesses(&profile), 0, "{sql}");
        assert!(bytes_scanned(&profile) > 0, "{sql}");
    }
    // NaN sorts above every number, yet floating statistics omit it.
    let (rows, profile) = query(&ctx, "SELECT max(ratio) FROM logs");
    assert!(
        matches!(rows.as_slice(), [row] if matches!(row.as_slice(), [ScalarValue::Float64(v)] if v.is_nan()))
    );
    assert_eq!(witnesses(&profile), 0);
}

/// Local files behind an object store that counts reads of the data region.
struct CountingStore {
    inner: LocalFileStore,
    data_end: u64,
    data_reads: AtomicUsize,
}

impl ObjectStore for CountingStore {
    fn schedules_reads(&self) -> bool {
        true
    }

    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        self.inner.file_len(key)
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<goose_io::object_store::Bytes, IoError>> {
        if start < self.data_end {
            self.data_reads.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.get_range(key, start, len)
    }
}

/// Moves the footer 64 KiB past the data pages, so the footer read on open cannot
/// also fetch them. Returns where the data region ends.
fn pad_footer(path: &std::path::Path) -> u64 {
    let mut bytes = std::fs::read(path).unwrap();
    let end = bytes.len();
    let metadata_len = u32::from_le_bytes(bytes[end - 8..end - 4].try_into().unwrap()) as usize;
    let footer = bytes.split_off(end - metadata_len - 8);
    let data_end = bytes.len() as u64;
    bytes.resize(bytes.len() + 64 * 1024, 0);
    bytes.extend(footer);
    std::fs::write(path, bytes).unwrap();
    data_end
}

#[test]
fn parquet_min_max_from_an_object_store_reads_only_the_footer() {
    let dir = TestDir::new("parquet-extrema-store");
    let path = write_logs(&dir).swap_remove(0);
    let store = Arc::new(CountingStore {
        inner: LocalFileStore::with_policy(LocalPathPolicy::default()),
        data_end: pad_footer(&path),
        data_reads: AtomicUsize::new(0),
    });
    let source = ParquetTableSource::open_with_object_store(
        "logs",
        vec![path],
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        ObjectStoreScanOptions::default(),
    )
    .unwrap();
    let mut ctx = SessionContext::new();
    ctx.register_table("logs", Arc::new(source));

    let (rows, profile) = query(&ctx, "SELECT min(seq), max(day) FROM logs");
    assert_eq!(
        rows,
        [vec![
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Date32(i32::try_from(ROWS_PER_FILE).unwrap() - 6_001),
        ]]
    );
    assert_eq!(witnesses(&profile), 1);
    assert_eq!(store.data_reads.load(Ordering::Relaxed), 0);

    // The same store does fetch data pages for a scan.
    let (_, profile) = query(&ctx, "SELECT sum(seq) FROM logs WHERE seq > 0");
    assert_eq!(witnesses(&profile), 0);
    assert!(store.data_reads.load(Ordering::Relaxed) > 0);
}
