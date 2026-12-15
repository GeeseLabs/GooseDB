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

use std::io::Write;
use std::time::Duration;

use serde_json::Value;
use serde_json::json;

use super::HttpOut;
use super::ParsedHttpRequest;
use super::query;
use crate::ControlError;
use crate::ControlPlane;
use crate::JobRecord;
use crate::JobRequest;
use crate::JobState;
use crate::jobs::PageError;
use crate::jobs::format::Encoder;
use crate::jobs::format::Format;
use crate::jobs::format::JsonWindow;
use crate::jobs::view::ResultQueryRequest;

fn error(code: u16, message: impl ToString) -> HttpOut {
    let message = goose_io::redact_uri_in_text(&message.to_string());
    if code == 404 {
        return HttpOut::json(404, &json!({"error": message}));
    }
    let error_code = match code {
        400 => goose_ir::ErrorCode::InvalidSql,
        403 => goose_ir::ErrorCode::AccessDenied,
        409 => goose_ir::ErrorCode::CasConflict,
        410 => goose_ir::ErrorCode::Expired,
        _ => goose_ir::ErrorCode::Internal,
    };
    HttpOut::json(
        code,
        &json!({"error":message, "error_code":error_code.as_str()}),
    )
}
fn number(req: &ParsedHttpRequest, key: &str, default: usize) -> exn::Result<usize, ControlError> {
    req.query
        .get(key)
        .map(|s| {
            s.parse()
                .map_err(|_| exn::Exn::new(ControlError::invalid_sql(format!("Invalid {key}"))))
        })
        .unwrap_or(Ok(default))
}
struct ChunkWriter(asyncband::mpsc::BoundedSender<crate::jobs::live::Packet>);
impl Write for ChunkWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = buf.len().min(64 * 1024);
        if n > 0 {
            crate::jobs::live::blocking_send_packet(
                &tokio::runtime::Handle::current(),
                &self.0,
                Ok(crate::jobs::live::ResultChunk::Data(buf[..n].to_vec())),
            )?;
        }
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
struct Window {
    offset: usize,
    rows: usize,
    index: usize,
    count: usize,
    total_rows: Option<usize>,
    source_total_rows: Option<usize>,
    next: Option<(usize, Value)>,
}
/// Encodes a result window on a blocking thread.
fn spawn_result_stream(
    source: crate::jobs::ResultData,
    format: Format,
    window: Window,
) -> crate::jobs::live::Body {
    spawn_chunk_producer(move |writer| stream_results(source, format, window, writer))
}

/// Runs `produce` on a blocking thread. Any failure, including a panic, reaches the response as
/// a stream error, so the client never receives a truncated body terminated as if complete.
fn spawn_chunk_producer<E>(
    produce: impl FnOnce(ChunkWriter) -> Result<(), E> + Send + 'static,
) -> crate::jobs::live::Body
where
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let (send, recv) = asyncband::mpsc::bounded(2);
    crate::spawn_blocking(move || {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            produce(ChunkWriter(send.clone()))
        }));
        let error = match outcome {
            Ok(Ok(())) => return,
            Ok(Err(e)) => std::io::Error::other(e),
            Err(_) => std::io::Error::other("Result encoder panicked"),
        };
        let _ = crate::jobs::live::blocking_send_packet(
            &tokio::runtime::Handle::current(),
            &send,
            Err(error),
        );
    });
    recv
}

fn stream_results(
    data: crate::jobs::ResultData,
    format: Format,
    window: Window,
    writer: ChunkWriter,
) -> Result<(), PageError> {
    let mut encoder = Encoder::new(
        writer,
        &data.schema,
        format,
        Some(JsonWindow {
            index: window.index,
            count: window.count,
            rows: window.rows,
            total_rows: window.total_rows,
            source_total_rows: window.source_total_rows,
            next: window.next,
        }),
    )?;
    data.visit(window.offset, window.rows, |batch| encoder.push(&batch))?;
    encoder.finish()
}

fn stream_error(job: &JobRecord) -> HttpOut {
    let code = job
        .error_code
        .as_deref()
        .and_then(goose_ir::ErrorCode::from_str_name)
        .unwrap_or(goose_ir::ErrorCode::Internal);
    HttpOut::error(&ControlError::new(
        code,
        job.error.as_deref().unwrap_or("Result stream failed"),
    ))
}

async fn results(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    mut record: JobRecord,
) -> HttpOut {
    if !record.state.terminal()
        && let Some(output) = control.jobs.live_output(&record.job_id)
    {
        let Some(format) =
            Format::negotiate(req.headers.get("accept")).filter(|f| *f != Format::Json)
        else {
            return error(406, "Unsupported live result format");
        };
        if ["offset", "chunk", "limit"]
            .iter()
            .any(|k| req.query.contains_key(*k))
        {
            return error(400, "Live results require an unwindowed stream");
        }
        let wait = match number(req, "wait_ms", 1_000) {
            Ok(n) => n.min(5_000),
            Err(e) => return error(400, e),
        };
        output.wait(Duration::from_millis(wait as u64)).await;
        use crate::jobs::live::Attachment;
        match output.attach(format) {
            Attachment::Attached(body, guard) => {
                let mut response = HttpOut::empty(200);
                response.stream = Some(body);
                response.live = Some(guard);
                response.content_type = format.media().into();
                return response.with_header("Vary", "Accept");
            }
            Attachment::AlreadyAttached => return error(409, "Result stream already attached"),
            Attachment::Pending | Attachment::Closed => {}
        }
    }
    // The first record was used to authorize this request. The job may have
    // failed or released its cursor between that read and our active lookup.
    if record.result_uri.as_deref() == Some("stream://pending") && !record.state.terminal() {
        let Some(current) = control.jobs.store.get(&record.job_id) else {
            return error(410, "Job expired");
        };
        if !current.state.terminal() {
            return HttpOut::json(202, &control.jobs.live_record(current));
        }
        record = current;
    }
    if record.result_uri.as_deref() == Some("stream://pending") && record.state.terminal() {
        return stream_error(&record);
    }
    if record.result_uri.as_deref() == Some("stream://consumed") {
        return error(410, "Result stream already consumed");
    }
    if record.state != JobState::Succeeded {
        return error(409, "Results are available after the job succeeds");
    }
    let Some(format) = Format::negotiate(req.headers.get("accept")) else {
        return error(406, "Unsupported result format");
    };
    let chunk = match number(req, "chunk", 0) {
        Ok(k) => k,
        Err(e) => return error(400, e),
    };
    let count = record.total_rows.div_ceil(crate::jobs::CHUNK_ROWS);
    if chunk >= count.max(1) {
        return error(404, "Unknown result chunk");
    }
    if req.query.contains_key("chunk") && req.query.contains_key("offset") {
        return error(400, "Specify either chunk or offset");
    }
    let offset = match number(req, "offset", chunk * crate::jobs::CHUNK_ROWS) {
        Ok(offset) => offset.min(record.total_rows),
        Err(e) => return error(400, e),
    };
    let max = if req.query.contains_key("chunk") {
        crate::jobs::CHUNK_ROWS
    } else {
        record.total_rows
    };
    let limit = match number(req, "limit", max) {
        Ok(n) => n.min(max),
        Err(e) => return error(400, e),
    };
    let rows = limit.min(record.total_rows - offset);
    let end = offset + rows;
    let window = Window {
        offset,
        rows,
        next: (format == Format::Json && end < record.total_rows).then(|| {
            (
                end,
                query::results_link(control, &record.job_id, end, limit.max(1)),
            )
        }),
        index: offset / crate::jobs::CHUNK_ROWS,
        count,
        total_rows: None,
        source_total_rows: None,
    };
    let manager = control.jobs.clone();
    let source = match crate::spawn_blocking(move || manager.data(&record)).await {
        Ok(Ok(s)) => s,
        Ok(Err(PageError::Expired)) => return error(410, "Results expired"),
        Ok(Err(e)) => return error(500, e),
        Err(e) => return error(500, e),
    };
    let mut response = HttpOut::empty(200);
    response.content_type = format.media().into();
    response.stream = Some(spawn_result_stream(source, format, window));
    response.with_header("Vary", "Accept")
}

pub(super) fn validate_workspace(req: &ParsedHttpRequest, control: &ControlPlane) -> HttpOut {
    let Ok(value) = serde_json::from_slice::<&serde_json::value::RawValue>(&req.body) else {
        return error(400, "Expected workspace text or object");
    };
    let dsl = serde_json::from_str::<String>(value.get()).ok();
    match crate::jobs::parse_remote_workspace(value) {
        Ok(spec) => {
            if let Err(err) = spec.authorize(control) {
                return HttpOut::error(&err);
            }
            let overlay = control.session_overlay();
            let session = overlay.catalog.read_session();
            let mut mode = session.config().stage_execution_mode.as_str();
            let declarations = match &spec {
                crate::jobs::RemoteWorkspace::Legacy(spec) => {
                    match spec.stage_execution_mode() {
                        Ok(Some(submitted)) => mode = submitted.as_str(),
                        Ok(None) => {}
                        Err(error) => return HttpOut::error(&ControlError::from_io(error)),
                    }
                    spec.mounts.len() + spec.secrets.len()
                }
                crate::jobs::RemoteWorkspace::V2(spec) => {
                    if let Err(error) = session.validate_workspace_v2(
                        spec,
                        &goose_io::workspace_v2::TrustPosture::RemoteUntrusted,
                    ) {
                        return HttpOut::error(&ControlError::from_dataframe(error));
                    }
                    mode = spec
                        .defaults
                        .stage_execution_mode
                        .as_deref()
                        .unwrap_or(mode);
                    spec.catalogs.len() + spec.auth.len() + spec.tables.len() + spec.views.len()
                }
            };
            let mut body = serde_json::json!({
                "declarations": declarations,
                "default_stage_execution_mode": mode,
            });
            if let crate::jobs::RemoteWorkspace::V2(spec) = &spec {
                body["digest"] = json!(spec.canonical_digest());
            }
            if let Some(source) = dsl
                && let Ok(inspection) = goose_io::workspace::document::Document::inspect(
                    &source,
                    goose_io::workspace::WorkspacePosture::RemoteUntrusted,
                )
            {
                body["plan"] = serde_json::json!(inspection.plan);
                body["formatted"] = serde_json::json!(inspection.formatted);
            }
            HttpOut::json(200, &body)
        }
        Err(e) => HttpOut::error(&e),
    }
}

pub(super) async fn route(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    tenant: goose_ir::TenantTag,
    explicit_tenant: Option<&str>,
) -> HttpOut {
    let path = req.path.strip_prefix("/api/v1/jobs").unwrap_or(&req.path);
    let wrong_coordinator = req
        .headers
        .get("x-goose-coordinator-id")
        .is_some_and(|id| id != &control.jobs.coordinator_id);
    if path.is_empty() {
        match req.method.as_str() {
            "POST" => {
                let Ok(wire) = serde_json::from_slice::<crate::jobs::JobEnvelope>(&req.body) else {
                    return error(400, "Invalid job request");
                };
                let mut q = match JobRequest::try_from(wire) {
                    Ok(q) => q,
                    Err(e) => return HttpOut::error(&e),
                };
                if wrong_coordinator && !q.inputs.is_empty() {
                    return error(409, "Job inputs belong to another coordinator");
                }
                q.limits.timeout_ms =
                    crate::http_server::request_timeout_ms(req, q.limits.timeout_ms);
                let wait = q
                    .wait_ms
                    .unwrap_or(if q.result_mode.as_deref() == Some("stream_arrow") {
                        0
                    } else {
                        1_000
                    })
                    .min(5_000);
                q.tenant = tenant.clone();
                let ctrl = control.clone();
                let mut j =
                    match crate::spawn_blocking(move || ctrl.jobs.submit(ctrl.clone(), q)).await {
                        Ok(Ok(j)) => j,
                        Ok(Err(e)) if e.code == goose_ir::ErrorCode::QuotaExceeded => {
                            return HttpOut::error(&e).with_header("Retry-After", "1");
                        }
                        Ok(Err(e)) => return HttpOut::error(&e),
                        Err(e) => return error(500, e),
                    };
                if wait > 0 {
                    let Some(record) = control
                        .jobs
                        .wait(&j.job_id, Duration::from_millis(wait))
                        .await
                    else {
                        return error(410, "Job expired");
                    };
                    j = record;
                }
                HttpOut::json(
                    if j.state.terminal() { 200 } else { 202 },
                    &control.jobs.live_record(j),
                )
            }
            "GET" => {
                let state = match req
                    .query
                    .get("state")
                    .map(|v| serde_json::from_value(Value::String(v.to_ascii_uppercase())))
                    .transpose()
                {
                    Ok(s) => s,
                    Err(_) => return error(400, "Invalid state"),
                };
                let limit = match number(req, "limit", 50) {
                    Ok(n) => n.min(1000),
                    Err(e) => return error(400, e),
                };
                let cursor = req.query.get("cursor").map(String::as_str);
                if cursor.is_some_and(|id| !crate::jobs::is_valid_job_id(id)) {
                    return HttpOut::error(&ControlError::invalid_sql("Invalid cursor"));
                }
                let (mut jobs, total) = control.jobs.store.list_before(
                    state,
                    limit + 1,
                    explicit_tenant,
                    (!control.principal.scopes.contains("cluster:admin"))
                        .then_some(control.principal.subject.as_str()),
                    cursor,
                );
                let more = jobs.len() > limit;
                jobs.truncate(limit);
                let jobs: Vec<_> = jobs
                    .into_iter()
                    .map(|j| control.jobs.live_record(j))
                    .collect();
                let next_cursor = jobs.last().filter(|_| more).map(|j| &j.job_id);
                HttpOut::json(
                    200,
                    &json!({
                        "total_count": total, "returned_count": jobs.len(), "truncated": more,
                        "next_cursor": next_cursor, "jobs": jobs,
                    }),
                )
            }
            _ => error(405, "Unsupported method"),
        }
    } else {
        let mut segments = path.trim_start_matches('/').split('/');
        let Some(id) = segments.next().filter(|s| crate::jobs::is_valid_job_id(s)) else {
            return error(404, "Unknown job");
        };
        enum Operation {
            Status,
            Cancel,
            Results,
            QueryResults,
            ColumnStats,
        }
        let op = match (req.method.as_str(), segments.next(), segments.next()) {
            ("GET", None, None) => Operation::Status,
            ("DELETE", None, None) => Operation::Cancel,
            ("GET", Some("results"), None) => Operation::Results,
            ("POST", Some("results"), None) => Operation::QueryResults,
            ("POST", Some("column-stats"), None) => Operation::ColumnStats,
            _ => return error(404, "Unknown job route"),
        };
        let durable = control.jobs.options.job_store_tier == crate::JobStoreTier::ObjectStore;
        if wrong_coordinator && !(durable && matches!(op, Operation::Status | Operation::Results)) {
            return error(409, "Job belongs to another coordinator");
        }
        let store = control.jobs.store.clone();
        let record = if durable {
            let id = id.to_owned();
            match crate::spawn_blocking(move || store.get(&id)).await {
                Ok(job) => job,
                Err(e) => return error(500, e),
            }
        } else {
            store.get(id)
        };
        let Some(j) = record.filter(|record| {
            explicit_tenant.is_none_or(|tid| tid == record.tenant_id)
                && (control.principal.scopes.contains("cluster:admin")
                    || record.owner_subject == control.principal.subject)
        }) else {
            return error(404, "Unknown job");
        };
        if wrong_coordinator && !j.state.terminal()
            || matches!(op, Operation::Cancel) && j.coordinator_id != control.jobs.coordinator_id
        {
            return error(409, "Job belongs to another coordinator");
        }
        match op {
            Operation::Status => {
                let wait = match number(req, "wait_ms", 0) {
                    Ok(n) => n.min(5_000),
                    Err(e) => return error(400, e),
                };
                if wait == 0 || j.state.terminal() {
                    return query::status(req, control, control.jobs.live_record(j));
                }
                match control
                    .jobs
                    .wait(id, Duration::from_millis(wait as u64))
                    .await
                {
                    Some(record) => query::status(req, control, record),
                    None => error(410, "Job expired"),
                }
            }
            Operation::Cancel => {
                let ctrl = control.clone();
                match crate::spawn_blocking(move || ctrl.jobs.cancel_job(&j.job_id)).await {
                    Ok(Ok(j)) => HttpOut::json(200, &control.jobs.live_record(j)),
                    Ok(Err(e)) => HttpOut::error(&e),
                    Err(e) => error(500, format!("Cancel task failed: {e}")),
                }
            }
            Operation::Results => results(req, control, j).await,
            Operation::QueryResults => query_results(req, control, j).await,
            Operation::ColumnStats => query_column_stats(req, control, j).await,
        }
    }
}

async fn query_results(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    record: JobRecord,
) -> HttpOut {
    if record.result_uri.as_deref() == Some("stream://pending") {
        return error(409, "Results are available after the job succeeds");
    }
    if record.result_uri.as_deref() == Some("stream://consumed") {
        return error(410, "Result stream already consumed");
    }
    if record.state != JobState::Succeeded {
        return error(409, "Results are available after the job succeeds");
    }
    let Some(format) = Format::negotiate(req.headers.get("accept")) else {
        return error(406, "Unsupported result format");
    };
    let query: ResultQueryRequest = if req.body.is_empty() {
        ResultQueryRequest::default()
    } else {
        match serde_json::from_slice(&req.body) {
            Ok(q) => q,
            Err(e) => return error(400, format!("Invalid result query request: {e}")),
        }
    };
    let source_total_rows = record.total_rows;
    let manager = control.jobs.clone();
    let id = record.job_id.clone();
    let (source, filtered_total, query) = match crate::spawn_blocking(move || {
        manager
            .query_view(&record, &query.filters, query.sort.as_ref())
            .map(|(source, total)| (source, total, query))
    })
    .await
    {
        Ok(Ok(view)) => view,
        Ok(Err(e)) => return HttpOut::error(&e),
        Err(e) => return error(500, format!("Result query task failed: {e}")),
    };
    let count = filtered_total.div_ceil(crate::jobs::CHUNK_ROWS);
    let offset = query.offset.unwrap_or(0).min(filtered_total);
    let limit = query
        .limit
        .unwrap_or(filtered_total)
        .min(filtered_total.saturating_sub(offset));
    let end = offset + limit;
    let window = Window {
        offset,
        rows: limit,
        index: offset / crate::jobs::CHUNK_ROWS,
        count,
        total_rows: Some(filtered_total),
        source_total_rows: Some(source_total_rows),
        next: (format == Format::Json && end < filtered_total).then(|| {
            let mut next = query::link(control, format!("/api/v1/jobs/{id}/results"));
            next["method"] = json!("POST");
            next["headers"]["Content-Type"] = json!("application/json");
            next["body"] = json!({"offset": end, "limit": limit.max(1),
                "filters": query.filters, "sort": query.sort});
            (end, next)
        }),
    };
    let mut response = HttpOut::empty(200);
    response.content_type = format.media().into();
    response.stream = Some(spawn_result_stream(source, format, window));
    response.with_header("Vary", "Accept")
}

async fn query_column_stats(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    record: JobRecord,
) -> HttpOut {
    if record.result_uri.as_deref() == Some("stream://consumed") {
        return error(410, "Result stream already consumed");
    }
    if record.state != JobState::Succeeded {
        return error(409, "Column stats are available after the job succeeds");
    }
    let body: ResultQueryRequest = if req.body.is_empty() {
        ResultQueryRequest::default()
    } else {
        match serde_json::from_slice(&req.body) {
            Ok(b) => b,
            Err(e) => return error(400, format!("Invalid column-stats request: {e}")),
        }
    };
    let ctrl = control.clone();
    // Sorting and paging do not change statistics for the full filtered result.
    let filters = body.filters;
    match crate::spawn_blocking(move || ctrl.jobs.column_stats_filtered(&record, &filters)).await {
        Ok(Ok(stats)) => HttpOut::json(200, &stats),
        Ok(Err(e)) => HttpOut::error(&e),
        Err(e) => error(500, format!("Column stats task failed: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt;

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_panicking_result_encoder_never_terminates_the_body() {
        for panics in [true, false] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let client = tokio::net::TcpStream::connect(listener.local_addr().unwrap());
            let (client, server) = tokio::join!(client, listener.accept());
            let mut client = client.unwrap();
            let (mut server, _) = server.unwrap();
            let mut out = HttpOut::empty(200);
            out.stream = Some(spawn_chunk_producer(move |mut writer| {
                writer.write_all(b"partial,")?;
                if panics {
                    panic!("encoder failure");
                }
                writer.write_all(b"rest")
            }));
            let written =
                crate::http_protocol::write_http_response(&mut server, out, false, true).await;
            assert_eq!(written.is_ok(), !panics);
            drop(server);
            let mut bytes = Vec::new();
            client.read_to_end(&mut bytes).await.unwrap();
            let text = String::from_utf8_lossy(&bytes);
            assert!(text.contains("partial,"), "{text}");
            assert_eq!(text.ends_with("0\r\n\r\n"), !panics, "{text}");
        }
    }
}
