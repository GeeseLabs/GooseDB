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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::TableScanSpec;
use goose_ir::WindowFunc;
use goose_sql::FuncRegistry;
use goose_types::DataType;
use goose_variant::VariantRef;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::TableSource;
use serde::Serialize;
use serde_json::json;

use super::HttpOut;
use super::ParsedHttpRequest;
use super::request_timeout_ms;
use super::spawn_checked;
use crate::ControlError;
use crate::ControlPlane;
use crate::FieldDto;
use crate::catalog::ResolvedCatalogTable;

pub(super) enum Route {
    Tables,
    Describe(String),
    Sample(String, usize),
    Functions(String, usize, usize),
}

impl Route {
    pub(super) fn parse(req: &ParsedHttpRequest) -> Option<Self> {
        if req.method != "GET" {
            return None;
        }
        let limit = req.query.get("limit").and_then(|s| s.parse::<usize>().ok());
        let offset = req
            .query
            .get("offset")
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(0);
        match req.path.as_str() {
            "/api/v1/tables" => Some(Self::Tables),
            "/api/v1/functions" => Some(Self::Functions(
                req.query.get("search").cloned().unwrap_or_default(),
                offset,
                limit.unwrap_or(100).min(500),
            )),
            path => {
                // The HTTP parser has already percent-decoded the path once.
                let path = path.strip_prefix("/api/v1/tables/")?;
                let (name, action) = path
                    .split_once('/')
                    .map_or((path, None), |(n, a)| (n, Some(a)));
                if name.is_empty() {
                    return None;
                }
                match action {
                    None => Some(Self::Describe(name.into())),
                    Some("sample") => {
                        Some(Self::Sample(name.into(), limit.unwrap_or(5).clamp(1, 50)))
                    }
                    _ => None,
                }
            }
        }
    }

    pub(super) async fn respond(self, req: &ParsedHttpRequest, ctrl: ControlPlane) -> HttpOut {
        let workspace = if matches!(self, Self::Functions(..))
            || req.body.is_empty() && !req.query.contains_key("workspace")
        {
            None
        } else {
            let raw = req
                .query
                .get("workspace")
                .map_or(req.body.as_slice(), String::as_bytes);
            #[derive(serde::Deserialize)]
            struct Envelope<'a> {
                #[serde(borrow)]
                workspace: &'a serde_json::value::RawValue,
            }
            let Ok(value) = serde_json::from_slice::<&serde_json::value::RawValue>(raw) else {
                return HttpOut::error(&ControlError::invalid_sql("Invalid discovery workspace"));
            };
            let value = serde_json::from_slice::<Envelope>(raw).map_or(value, |e| e.workspace);
            if matches!(value.get(), "null" | "{}") {
                None
            } else {
                match crate::jobs::parse_remote_workspace(value) {
                    Ok(spec) => Some(spec),
                    Err(err) => return HttpOut::error(&err),
                }
            }
        };
        let limits = match &workspace {
            Some(crate::jobs::RemoteWorkspace::V2(spec)) => {
                goose_dataframe::context::workspace_limits(spec)
            }
            _ => Default::default(),
        };
        let timeout = request_timeout_ms(req, None)
            .into_iter()
            .chain(limits.timeout_ms)
            .min();
        spawn_checked("Catalog inspection failed", move || {
            let _context = ctrl.global.enter();
            let _tenant = ctrl.enter_tenant();
            let _limits = ctrl.enter_inspection_limits(timeout);
            check_time()?;
            let ctrl = if workspace.is_some() {
                ctrl.session_overlay()
            } else {
                ctrl.catalog_context()
            };
            let budget = ScanByteBudget::tracked(
                ScanByteBudget::current()
                    .remaining()
                    .into_iter()
                    .chain(limits.max_scan_bytes)
                    .min(),
            );
            budget
                .set_read_limits(
                    ctrl.query_read_limits(
                        None,
                        limits
                            .max_inflight_reads
                            .and_then(std::num::NonZeroU32::new),
                    )?,
                )
                .map_err(ControlError::from_io)?;
            let _scan = budget.enter();
            if let Some(spec) = workspace {
                spec.authorize(&ctrl)?;
                spec.apply(&ctrl)?;
            }
            let response = match self {
                Self::Tables => tables(&ctrl),
                Self::Functions(search, offset, limit) => functions(&search, offset, limit),
                Self::Describe(name) => {
                    let table = ctrl.resolve_catalog_table(&name)?;
                    check_time()?;
                    describe(&ctrl, table)?
                }
                Self::Sample(name, limit) => {
                    sample(&ctrl, &ctrl.resolve_catalog_table(&name)?, limit)?
                }
            };
            check_time()?;
            Ok(response)
        })
        .await
        .unwrap_or_else(|error| HttpOut::error(&error))
    }
}

fn check_time() -> exn::Result<(), ControlError> {
    if QueryDeadline::current().remaining_ms() == Some(0) {
        exn::bail!(ControlError::timeout("Catalog inspection timed out"));
    }
    Ok(())
}

fn tables(ctrl: &ControlPlane) -> HttpOut {
    let view = ctrl.catalog_view();
    let mut schemas = BTreeMap::new();
    for (catalog, members) in &view.catalogs {
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for name in members {
            let rest = name.split_once('.').map_or(name.as_str(), |(_, rest)| rest);
            let schema = rest.rsplit_once('.').map_or("main", |(ns, _)| ns);
            groups.entry(schema).or_default().push(name);
        }
        schemas.insert(catalog, groups);
    }
    HttpOut::json(
        200,
        &json!({"tables": view.tables, "catalogs": view.catalogs, "schemas": schemas}),
    )
}

// Bind the resolved source directly. No request or column name is parsed as SQL.
fn read_rows(
    ctrl: &ControlPlane,
    source: &Arc<dyn TableSource>,
    projection: Option<Vec<usize>>,
    limit: usize,
) -> exn::Result<Vec<RowVector>, ControlError> {
    let budget = ScanByteBudget::tracked(None).with_ambient_limit();
    budget
        .set_read_limits(ctrl.query_read_limits(None, None)?)
        .map_err(ControlError::from_io)?;
    let _budget = budget.enter();
    let _active = ctrl.cluster.begin_query();
    let mut session = ctrl.catalog.read_session().fork_for_discovery(None);
    session.set_tenant(ctrl.tenant());
    session.set_caller_identity(ctrl.caller.clone());
    if let Some(bytes) = ctrl.principal.quota.max_memory_bytes {
        session.clamp_memory_limit(usize::try_from(bytes).unwrap_or(usize::MAX));
    }
    let mut scan = TableScanSpec::new("discovery", source.schema().with_global_ids());
    session.register_table(scan.table_name.clone(), source.clone());
    scan.projection = projection;
    scan.limit = Some(limit);
    let plan = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::TableScan(scan)),
        skip: 0,
        fetch: Some(limit),
    };
    session
        .execute_logical_plan(goose_dataframe::context::StatementPlan::standalone(plan))
        .map(|(rows, _)| rows)
        .map_err(ControlError::from_dataframe)
}

fn sample(
    ctrl: &ControlPlane,
    table: &ResolvedCatalogTable,
    limit: usize,
) -> exn::Result<HttpOut, ControlError> {
    let (schema, batches) = if let Some(source) = &table.source {
        (
            source.schema().clone(),
            read_rows(ctrl, source, None, limit)?,
        )
    } else {
        let state = ctrl.catalog.read_state();
        let name = &table.record.name;
        let mut session = state.session.fork_for_discovery(None);
        if let Some(bytes) = ctrl.principal.quota.max_memory_bytes {
            session.clamp_memory_limit(usize::try_from(bytes).unwrap_or(usize::MAX));
        }
        let schema = session
            .view_schema(name)
            .ok_or_else(|| ControlError::table_not_found("Table unavailable"))?
            .clone();
        let mut plan = LogicalPlan::Limit {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                name,
                schema.with_global_ids(),
            ))),
            skip: 0,
            fetch: Some(limit),
        };
        goose_sql::SchemaProvider::expand_views(
            &session,
            &mut plan,
            &goose_sql::SqlBinder::new(&session),
        )
        .map_err(ControlError::from_sql)?;
        let statement = goose_sql::SqlStatement::Query(plan);
        ctrl.authorize_statement(&state, &statement)?;
        drop(state);
        let goose_sql::SqlStatement::Query(plan) = statement else {
            unreachable!()
        };
        let _active = ctrl.cluster.begin_query();
        let (batches, _) = session
            .execute_logical_plan(goose_dataframe::context::StatementPlan::standalone(plan))
            .map_err(ControlError::from_dataframe)?;
        (schema, batches)
    };
    let (fields, rows, _, _) = crate::batches_to_json_rows(&schema, &batches, limit);
    let columns: Vec<_> = fields.iter().map(|f| &f.name).collect();
    let types: Vec<_> = fields.iter().map(|f| &f.data_type).collect();
    Ok(HttpOut::json(
        200,
        &json!({
            "table": table.record.name, "columns": columns, "types": types,
            "sampled_rows": rows.len(), "rows": rows
        }),
    ))
}

const OBSERVATION_TIMEOUT_MS: u64 = 1_000;
const OBSERVATION_ROWS: usize = 64;
const MAX_PATHS: usize = 64;
const MAX_DEPTH: usize = 6;
const MAX_KEY_BYTES: usize = 256;
const ARRAY_SAMPLE: usize = 16;
type Paths = BTreeMap<String, String>;

#[derive(Serialize)]
struct Column<'a> {
    #[serde(flatten)]
    field: &'a FieldDto,
    #[serde(skip_serializing_if = "Option::is_none")]
    observed_paths: Option<Paths>,
}

#[derive(Serialize)]
struct DescribeResponse<'a> {
    table: &'a crate::TableRecord,
    kind: crate::catalog::TableKind,
    columns: Vec<Column<'a>>,
    estimated_rows: Option<u64>,
    estimated_bytes: Option<u64>,
    #[serde(flatten)]
    maintenance: crate::TableMaintenanceReport,
}

fn describe(
    ctrl: &ControlPlane,
    table: ResolvedCatalogTable,
) -> exn::Result<HttpOut, ControlError> {
    let record = table.record.clone();
    let mut columns: Vec<_> = record
        .schema_fields
        .iter()
        .map(|field| Column {
            field,
            observed_paths: None,
        })
        .collect();
    if let Some(source) = &table.source {
        infer_paths(ctrl, source, &mut columns);
    }
    let maintenance = table.maintenance()?;
    Ok(HttpOut::json(
        200,
        &DescribeResponse {
            table: &record,
            kind: record.kind,
            columns,
            estimated_rows: record.estimated_rows,
            estimated_bytes: record.estimated_bytes,
            maintenance,
        },
    ))
}

fn infer_paths(ctrl: &ControlPlane, source: &Arc<dyn TableSource>, columns: &mut [Column<'_>]) {
    let indices: Vec<_> = source
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(i, f)| (f.data_type == DataType::Variant).then_some(i))
        .collect();
    if indices.is_empty() {
        return;
    }
    let budget_ms = QueryDeadline::current()
        .remaining_ms()
        .map_or(OBSERVATION_TIMEOUT_MS, |rem| {
            rem.min(OBSERVATION_TIMEOUT_MS)
        });
    if budget_ms == 0 {
        return;
    }
    let _deadline = QueryDeadline::after_ms(Some(budget_ms)).enter();
    let Ok(batches) = read_rows(ctrl, source, Some(indices.clone()), OBSERVATION_ROWS) else {
        return;
    };
    for (slot, index) in indices.into_iter().enumerate() {
        let mut paths = Paths::new();
        for batch in &batches {
            for row in batch.active_indices() {
                if let Some(value) = batch.column(slot).variant_at(row) {
                    observe(value, "", 0, &mut paths);
                }
            }
        }
        columns[index].observed_paths = (!paths.is_empty()).then_some(paths);
    }
}

fn observe(value: VariantRef<'_>, prefix: &str, depth: usize, paths: &mut Paths) {
    let VariantRef::Object(object) = value else {
        return;
    };
    if depth >= MAX_DEPTH {
        return;
    }
    for (key, child) in object.iter() {
        if QueryDeadline::current().remaining_ms() == Some(0) {
            break;
        }
        if key.len() > MAX_KEY_BYTES {
            continue;
        }
        let path = if key.is_empty() || key.trim() != key || key.contains(['.', '[', '$']) {
            format!("{prefix}[{}]", json!(key))
        } else if prefix.is_empty() {
            key.to_owned()
        } else {
            format!("{prefix}.{key}")
        };
        let ty = observed_type(child);
        if let Some(old) = paths.get_mut(&path) {
            if old == "NULL" {
                old.clone_from(&ty);
            } else if ty != "NULL" && *old != ty {
                *old = "VARIANT".into();
            }
        } else if paths.len() < MAX_PATHS {
            paths.insert(path.clone(), ty);
        } else {
            continue;
        }
        observe(child, &path, depth + 1, paths);
    }
}

fn observed_type(value: VariantRef<'_>) -> String {
    match value {
        VariantRef::JsonNull => "NULL",
        VariantRef::Boolean(_) => "BOOLEAN",
        VariantRef::Int(_) => "INT64",
        VariantRef::UInt(n) if i64::try_from(n).is_ok() => "INT64",
        VariantRef::UInt(_) => "UINT64",
        VariantRef::Float(_) => "FLOAT64",
        VariantRef::Decimal(..) => "DECIMAL",
        VariantRef::Date32(_) => "DATE",
        VariantRef::TimestampMicros(_) => "TIMESTAMP",
        VariantRef::String(_) => "UTF8",
        VariantRef::Binary(_) => "BINARY",
        VariantRef::Object(_) => "OBJECT",
        VariantRef::Array(items) => {
            let mut types = items
                .iter()
                .take(ARRAY_SAMPLE)
                .filter(|v| !v.is_json_null())
                .map(|v| match v {
                    VariantRef::Array(_) => "VARIANT".into(),
                    _ => observed_type(v),
                });
            if let Some(first) = types.next()
                && types.all(|ty| ty == first)
            {
                return format!("ARRAY<{first}>");
            }
            "ARRAY<VARIANT>"
        }
    }
    .into()
}

fn functions(search: &str, offset: usize, limit: usize) -> HttpOut {
    let registry = FuncRegistry::get();
    let search = search.to_ascii_lowercase();
    // Distinct execution implementations can share a SQL name and kind.
    let mut matches = BTreeMap::<_, BTreeSet<_>>::new();
    let mut add = |name: &str, kind: &'static str, call: &str| {
        let name = name.to_ascii_lowercase();
        if name.contains(&search) {
            let over = if kind == "window" { " OVER (...)" } else { "" };
            let signature = format!("{name}{call}{over}");
            matches.entry((name, kind)).or_default().insert(signature);
        }
    };
    for &func in ScalarFunc::ALL {
        let Some(entry) = registry.scalar(func) else {
            continue;
        };
        let sig = &entry.sig;
        match func {
            // Operators and internal calls have no corresponding SQL function.
            ScalarFunc::ConcatStrict
            | ScalarFunc::Like
            | ScalarFunc::SamplePriority
            | ScalarFunc::MakeArray
            | ScalarFunc::ExtractYear
            | ScalarFunc::ExtractMonth
            | ScalarFunc::ExtractDay
            | ScalarFunc::ExtractEpoch => continue,
            ScalarFunc::DateBin | ScalarFunc::TimeBucket => {
                add(sig.name, "scalar", "(interval, timestamp[, origin])")
            }
            _ => {
                for count in sig.min_args..=sig.max_args.unwrap_or(sig.min_args) {
                    let mut args = (1..=count).map(|i| format!("arg{i}")).collect::<Vec<_>>();
                    if sig.max_args.is_none() {
                        args.push("...".into());
                    }
                    add(sig.name, "scalar", &format!("({})", args.join(", ")));
                }
            }
        }
    }
    for entry in registry.aggregates() {
        let call = match entry.func {
            AggFunc::PercentileCont | AggFunc::PercentileDisc => {
                "(quantile) WITHIN GROUP (ORDER BY value)"
            }
            AggFunc::Mode => "() WITHIN GROUP (ORDER BY value)",
            AggFunc::Corr | AggFunc::CovarPop | AggFunc::CovarSamp => "(x, y)",
            AggFunc::ArgMin | AggFunc::ArgMax => "(value, key)",
            AggFunc::StringAgg => "(value[, separator])",
            AggFunc::ApproxCountDistinct => "(value[, error])",
            AggFunc::Count => "(* | value)",
            _ => "(value)",
        };
        add(entry.name, "aggregate", call);
    }
    for entry in registry.windows() {
        let call = match entry.func {
            WindowFunc::Lag | WindowFunc::Lead => "(value[, offset[, default]])",
            WindowFunc::Count => "(* | value)",
            func if func.is_rank() => "()",
            _ => "(value)",
        };
        add(entry.name, "window", call);
    }
    let total = matches.len();
    let functions: Vec<_> = matches
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(
            |((name, kind), signatures)| json!({"name": name, "kind": kind, "signatures": signatures}),
        )
        .collect();
    let has_more = offset.saturating_add(functions.len()) < total;
    HttpOut::json(
        200,
        &json!({
            "total": total,
            "offset": offset,
            "has_more": has_more,
            "functions": functions
        }),
    )
}

#[cfg(test)]
mod tests {
    use goose_io::auth::Principal;
    use goose_io::auth::StaticTokens;
    use serde_json::Value;

    use super::*;
    use crate::JobOptions;
    use crate::MemoryJobStore;
    use crate::http_protocol::read_http_request;
    use crate::http_server::route_request;
    use crate::jobs::Authenticator;

    async fn get(control: &ControlPlane, target: &str, status: u16) -> Value {
        let mut bytes = format!("GET /api/v1/{target} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer fixture\r\n\r\n").into_bytes();
        let req = read_http_request(&mut tokio::io::empty(), &mut bytes, |_, _| false)
            .await
            .unwrap()
            .unwrap();
        let response = route_request(req, ([127, 0, 0, 1], 80).into(), control).await;
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(response.status, status, "{target} {body}");
        body
    }

    #[tokio::test]
    async fn catalog_names_round_trip_with_variant_paths() {
        let control = ControlPlane::new(Default::default());
        let listing = get(&control, "tables", 200).await;
        let name = "sample.telemetry.events";
        assert!(
            listing["schemas"]["sample"]["telemetry"]
                .as_array()
                .unwrap()
                .contains(&json!(name))
        );
        for target in [name, "telemetry.events", "sample%2Etelemetry%2Eevents"] {
            let body = get(&control, &format!("tables/{target}"), 200).await;
            assert_eq!(body["table"]["name"], name);
            assert!(body["table"]["schema_fields"].is_array());
            assert_eq!(body["table_name"], name);
            let columns = body["columns"].as_array().unwrap();
            assert!(columns[0].get("observed_paths").is_none());
            let payload = columns.iter().find(|c| c["name"] == "payload").unwrap();
            assert_eq!(payload["data_type"], "VARIANT");
            let paths = &payload["observed_paths"];
            assert_eq!(paths["request.method"], "UTF8");
            assert_eq!(paths["response.status"], "INT64");
            assert_eq!(paths["tags"], "ARRAY<UTF8>");
        }
    }

    #[tokio::test]
    async fn samples_are_bounded_and_names_are_literal() {
        let control = ControlPlane::new(Default::default());
        for (target, count) in [
            ("sample.telemetry.events/sample?limit=3", 3),
            ("telemetry.events/sample", 5),
            ("telemetry.events/sample?limit=0", 1),
            ("telemetry.events/sample?limit=999", 50),
        ] {
            let body = get(&control, &format!("tables/{target}"), 200).await;
            assert_eq!(body["table"], "sample.telemetry.events");
            assert_eq!(body["sampled_rows"], count);
            assert_eq!(body["rows"].as_array().unwrap().len(), count);
            let width = body["columns"].as_array().unwrap().len();
            assert_eq!(body["types"].as_array().unwrap().len(), width);
            assert_eq!(body["rows"][0].as_array().unwrap().len(), width);
        }
        let data = control
            .execute_sql("SELECT 42 AS id, parse_json('[]') AS empty_array", None)
            .unwrap();
        control
            .catalog
            .register_memory("odd \"name;--", data.schema, data.batches);
        let name = "tables/odd%20%22name%3B--";
        let body = get(&control, name, 200).await;
        assert!(body["columns"][1].get("observed_paths").is_none());
        let body = get(&control, &format!("{name}/sample"), 200).await;
        assert_eq!(body["rows"], json!([[42, []]]));
        for target in [
            "tables/missing",
            "tables/missing/sample",
            "tables/events%3BSELECT%201/sample",
        ] {
            assert_eq!(
                get(&control, target, 404).await["error_code"],
                "table_not_found"
            );
        }
    }

    #[tokio::test]
    async fn each_variant_column_has_its_own_paths_and_sampling_is_optional() {
        let control = ControlPlane::new(Default::default());
        let data = control
            .execute_sql(
                r#"SELECT parse_json('{"x":true}') AS a, 10 AS id, parse_json('{"y":1}') AS b"#,
                None,
            )
            .unwrap();
        control
            .catalog
            .register_memory("items", data.schema, data.batches);
        let body = get(&control, "tables/items", 200).await;
        assert_eq!(body["columns"][0]["observed_paths"], json!({"x":"BOOLEAN"}));
        assert_eq!(body["columns"][2]["observed_paths"], json!({"y":"INT64"}));

        let table = control.resolve_catalog_table("items").unwrap();
        let _deadline = QueryDeadline::after_ms(Some(0)).enter();
        let response = describe(&control, table).unwrap();
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(body["columns"][0]["data_type"], "VARIANT");
        assert!(body["columns"][0].get("observed_paths").is_none());
    }

    #[test]
    fn observed_paths_are_bounded_and_unambiguous() {
        let mut paths = Paths::new();
        let data =
            goose_variant::parse_json(r#"{"a.b":1,"a":{"b":{"c":{"d":{"e":{"f":{"g":1}}}}}}}"#)
                .unwrap();
        observe(data.as_ref(), "", 0, &mut paths);
        assert!(paths.contains_key(r#"["a.b"]"#));
        assert!(paths.contains_key("a.b.c.d.e.f"));
        assert!(!paths.contains_key("a.b.c.d.e.f.g"));
        for i in 0..100 {
            let data = goose_variant::parse_json(&format!(r#"{{"k{i}":1}}"#)).unwrap();
            observe(data.as_ref(), "", 0, &mut paths);
        }
        assert_eq!(paths.len(), MAX_PATHS);

        // Existing paths still refine from NULL even after MAX_PATHS is reached.
        let mut capped = Paths::new();
        let mut fields = vec![r#""x":null"#.to_owned()];
        fields.extend((1..MAX_PATHS).map(|i| format!(r#""p{i}":1"#)));
        let row1 = goose_variant::parse_json(&format!("{{{}}}", fields.join(","))).unwrap();
        let row2 = goose_variant::parse_json(r#"{"x":true,"extra":1}"#).unwrap();
        observe(row1.as_ref(), "", 0, &mut capped);
        observe(row2.as_ref(), "", 0, &mut capped);
        assert_eq!(capped.len(), MAX_PATHS);
        assert_eq!(capped.get("x").map(String::as_str), Some("BOOLEAN"));
        assert!(!capped.contains_key("extra"));
    }

    #[tokio::test]
    async fn empty_table_sample_retains_columns_and_types() {
        let control = ControlPlane::new(Default::default());
        let data = control
            .execute_sql("SELECT 1 AS id, 'a' AS label WHERE 1 = 0", None)
            .unwrap();
        control
            .catalog
            .register_memory("empty_items", data.schema, data.batches);
        let body = get(&control, "tables/empty_items/sample", 200).await;
        assert_eq!(body["table"], "empty_items");
        assert_eq!(body["sampled_rows"], 0);
        assert_eq!(body["rows"], json!([]));
        assert_eq!(body["columns"], json!(["id", "label"]));
        assert_eq!(body["types"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn functions_filter_before_limiting() {
        let control = ControlPlane::new(Default::default());
        let body = get(&control, "functions?search=PeRcEnTiLe&limit=1", 200).await;
        assert_eq!(body["total"], 2);
        assert_eq!(body["offset"], 0);
        assert_eq!(body["has_more"], true);
        let results = body["functions"].as_array().unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0]["name"], "percentile_cont");
        assert_eq!(results[0]["kind"], "aggregate");
        assert!(
            results[0]["signatures"][0]
                .as_str()
                .unwrap()
                .contains("WITHIN GROUP")
        );
        let page2 = get(
            &control,
            "functions?search=percentile&offset=1&limit=1",
            200,
        )
        .await;
        assert_eq!(page2["total"], 2);
        assert_eq!(page2["offset"], 1);
        assert_eq!(page2["has_more"], false);
        assert_eq!(page2["functions"][0]["name"], "percentile_disc");
        get(&control, "functions?offset=abc", 400).await;
        get(&control, "functions?limit=abc", 400).await;
        let body = get(&control, "functions?search=", 200).await;
        assert_eq!(body["functions"].as_array().unwrap().len(), 100);
        let all = get(&control, "functions?limit=999", 200).await;
        let results = all["functions"].as_array().unwrap();
        assert_eq!(all["total"], results.len());
        assert!(
            results
                .iter()
                .any(|f| f["kind"] == "window" && f["name"] == "lag")
        );
        assert!(
            results
                .iter()
                .any(|f| f["kind"] == "scalar" && f["name"] == "upper")
        );
    }

    #[tokio::test]
    async fn discovery_requires_read_scope() {
        for (scope, status) in [("query:read", 200), ("query:write", 403)] {
            let mut principal = Principal::operator();
            principal.scopes = [scope.to_owned()].into();
            let mut tokens = StaticTokens::default();
            tokens.add("fixture", principal).unwrap();
            let control = ControlPlane::new(Default::default())
                .with_job_store(
                    Arc::new(MemoryJobStore::new(4)),
                    JobOptions {
                        authenticator: Some(Authenticator::Static(tokens)),
                        ..Default::default()
                    },
                )
                .unwrap();
            for target in [
                "tables",
                "tables/sample.tpch.region",
                "tables/sample.tpch.region/sample",
                "functions",
            ] {
                get(&control, target, status).await;
            }
        }
    }
}
