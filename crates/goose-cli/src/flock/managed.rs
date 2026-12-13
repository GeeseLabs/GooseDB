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

//! Managed local Flocks: shared loopback pools that clients join with `--flock <name>`
//! and leave at any time while the pool scales workers on demand and shuts down on idle.

use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use fastant::Instant;
use goose_control::ControlPlane;
use goose_control::HttpControlServer;
use goose_exec::distributed::transport::RpcAuthToken;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use goose_io::auth::generate_dev_token;
use goose_io::workspace::WorkspacePosture;
use parking_lot::Mutex;
use reqwest::Method;
use serde::Deserialize;
use serde::Serialize;

use super::LocalConfig;
use super::LocalProvisioner;
use super::LocalWorkers;
use crate::cli::FlockArgs;
use crate::cli::FlockCommand;
use crate::cli::FlockOutputFormat;
use crate::client::Remote;
use crate::config;
use crate::config::CoordinatorTarget;
use crate::error::CliError;
use crate::output::stdout_line;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FlockRecord {
    name: String,
    endpoint: String,
    coordinator_id: String,
    pid: u32,
    size: String,
    cpu: usize,
    memory_bytes: usize,
    max_nodes: usize,
    idle_secs: u64,
    reader_token_file: PathBuf,
    admin_token_file: PathBuf,
}

fn validate_name(name: &str) -> exn::Result<(), CliError> {
    let valid = !name.is_empty()
        && name.len() <= 63
        && name.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
    if !valid {
        exn::bail!(CliError::invalid_arg(format!(
            "Invalid Flock name '{name}'. Expected a lowercase identifier ([a-z][a-z0-9_-]{{0,62}})"
        )));
    }
    Ok(())
}

fn flocks_root() -> PathBuf {
    if let Some(dir) = config::non_empty_env("GOOSE_FLOCK_DIR") {
        return PathBuf::from(dir);
    }
    if let Some(cache) = config::non_empty_env("XDG_CACHE_HOME") {
        return PathBuf::from(cache).join("goose").join("flocks");
    }
    if let Some(home) = config::non_empty_env("HOME") {
        return PathBuf::from(home)
            .join(".cache")
            .join("goose")
            .join("flocks");
    }
    std::env::temp_dir().join("goose-flocks")
}

fn flock_dir(name: &str) -> PathBuf {
    flocks_root().join(name)
}

fn create_private_dir(path: &Path) -> exn::Result<(), CliError> {
    fs::create_dir_all(path).map_err(CliError::from_output)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))
            .map_err(CliError::from_output)?;
    }
    Ok(())
}

fn write_private_file(path: &Path, content: &str) -> exn::Result<(), CliError> {
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .map_err(CliError::from_output)?;
        file.write_all(content.as_bytes())
            .map_err(CliError::from_output)?;
    }
    #[cfg(not(unix))]
    {
        fs::write(path, content).map_err(CliError::from_output)?;
    }
    Ok(())
}

fn endpoint_reachable(endpoint: &str) -> bool {
    let Some(addr) = endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"))
    else {
        return false;
    };
    let host_port = addr.split('/').next().unwrap_or_default();
    let Ok(addrs) = std::net::ToSocketAddrs::to_socket_addrs(host_port) else {
        return false;
    };
    for sock in addrs {
        if std::net::TcpStream::connect_timeout(&sock, Duration::from_millis(150)).is_ok() {
            return true;
        }
    }
    false
}

fn read_live_record(name: &str) -> Option<FlockRecord> {
    if validate_name(name).is_err() {
        return None;
    }
    let dir = flock_dir(name);
    let state_path = dir.join("state.json");
    let raw = fs::read_to_string(&state_path).ok()?;
    let record: FlockRecord = serde_json::from_str(&raw).ok()?;
    if endpoint_reachable(&record.endpoint) {
        Some(record)
    } else {
        let _ = fs::remove_dir_all(&dir);
        None
    }
}

/// Look up a running local managed Flock by name for `--flock <name>`.
pub(crate) fn lookup_live(name: &str) -> Option<(String, PathBuf)> {
    let record = read_live_record(name)?;
    Some((record.endpoint, record.reader_token_file))
}

fn wants_json(json: bool, format: Option<FlockOutputFormat>) -> bool {
    json || matches!(format, Some(FlockOutputFormat::Json))
}

pub(crate) async fn handle_command(cmd: FlockCommand) -> exn::Result<(), CliError> {
    match cmd {
        FlockCommand::Up {
            name,
            size,
            max_nodes,
            idle_secs,
            workspace,
            json,
            format,
        } => {
            start_flock(
                name,
                size,
                max_nodes,
                idle_secs,
                workspace,
                wants_json(json, format),
            )
            .await
        }
        FlockCommand::Ls { json, format } => list_flocks(wants_json(json, format)),
        FlockCommand::Status { name, json, format } => {
            status_flock(&name, wants_json(json, format)).await
        }
        FlockCommand::Down { name, json, format } => {
            stop_flock(&name, wants_json(json, format)).await
        }
        FlockCommand::ServeInternal {
            name,
            size,
            max_nodes,
            idle_secs,
            state_dir,
            workspace,
        } => serve_internal(name, size, max_nodes.get(), idle_secs, state_dir, workspace).await,
    }
}

async fn start_flock(
    name: String,
    size: String,
    max_nodes: Option<std::num::NonZeroUsize>,
    idle_secs: u64,
    workspace: Option<String>,
    json: bool,
) -> exn::Result<(), CliError> {
    validate_name(&name)?;
    if idle_secs == 0 {
        exn::bail!(CliError::invalid_arg(
            "Expected --idle-secs to be at least 1"
        ));
    }
    let resolved = LocalConfig::resolve(&FlockArgs {
        size: Some(size.clone()),
        max_nodes,
    })?
    .expect("size is set");
    if read_live_record(&name).is_some() {
        exn::bail!(CliError::invalid_arg(format!(
            "Local Flock '{name}' is already running. Use 'goose flock status {name}' or 'goose flock down {name}'."
        )));
    }
    let dir = flock_dir(&name);
    let _ = fs::remove_dir_all(&dir);
    create_private_dir(&dir)?;

    let exe = std::env::current_exe().map_err(CliError::from_output)?;
    let mut cmd = Command::new(exe);
    cmd.args([
        "flock",
        "_serve",
        "--name",
        &name,
        "--size",
        &size,
        "--max-nodes",
        &resolved.max_nodes.to_string(),
        "--idle-secs",
        &idle_secs.to_string(),
        "--state-dir",
    ])
    .arg(&dir);
    if let Some(ws) = workspace {
        cmd.args(["--workspace", &ws]);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Put the managed coordinator in its own process group so it survives
        // when the invoking shell, subshell, or agent tool call exits.
        cmd.process_group(0);
    }
    let mut child = cmd.spawn().map_err(CliError::from_output)?;

    let state_path = dir.join("state.json");
    let err_path = dir.join("startup.err");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(raw) = fs::read_to_string(&state_path)
            && let Ok(record) = serde_json::from_str::<FlockRecord>(&raw)
            && endpoint_reachable(&record.endpoint)
        {
            if json {
                return stdout_line(format_args!(
                    "{}",
                    serde_json::json!({
                        "name": record.name,
                        "state": "Running",
                        "endpoint": record.endpoint,
                        "coordinator_id": record.coordinator_id,
                        "pid": record.pid,
                        "size": record.size,
                        "cpu": record.cpu,
                        "memory_bytes": record.memory_bytes,
                        "max_nodes": record.max_nodes,
                        "idle_secs": record.idle_secs,
                    })
                ));
            }
            return stdout_line(format_args!(
                "Flock '{}' running at {} (coordinator {}, up to {} node(s), idle shutdown {}s). Join with: goose --flock {}",
                record.name,
                record.endpoint,
                record.coordinator_id,
                record.max_nodes,
                record.idle_secs,
                record.name
            ));
        }
        if let Ok(Some(status)) = child.try_wait() {
            let detail = fs::read_to_string(&err_path)
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| format!("supervisor exited with {status}"));
            let _ = fs::remove_dir_all(&dir);
            exn::bail!(CliError::internal(format!(
                "Failed to start local Flock '{name}': {detail}"
            )));
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            let _ = fs::remove_dir_all(&dir);
            exn::bail!(CliError::transport(format!(
                "Timed out starting local Flock '{name}'"
            )));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn list_flocks(json: bool) -> exn::Result<(), CliError> {
    let root = flocks_root();
    let mut records = Vec::new();
    if let Ok(entries) = fs::read_dir(&root) {
        for entry in entries.flatten() {
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if let Some(record) = read_live_record(&name) {
                records.push(record);
            }
        }
    }
    records.sort_by(|a, b| a.name.cmp(&b.name));
    if json {
        let items: Vec<_> = records
            .iter()
            .map(|r| {
                serde_json::json!({
                    "name": r.name,
                    "state": "Running",
                    "endpoint": r.endpoint,
                    "coordinator_id": r.coordinator_id,
                    "pid": r.pid,
                    "size": r.size,
                    "max_nodes": r.max_nodes,
                    "idle_secs": r.idle_secs,
                })
            })
            .collect();
        return stdout_line(format_args!("{}", serde_json::json!(items)));
    }
    if records.is_empty() {
        return stdout_line(format_args!("No running local Flocks."));
    }
    stdout_line(format_args!(
        "NAME             SIZE        MAX_NODES  IDLE  ENDPOINT"
    ))?;
    for r in records {
        stdout_line(format_args!(
            "{:<16} {:<11} {:>9}  {:>3}s  {}",
            r.name, r.size, r.max_nodes, r.idle_secs, r.endpoint
        ))?;
    }
    Ok(())
}

async fn status_flock(name: &str, json: bool) -> exn::Result<(), CliError> {
    validate_name(name)?;
    let Some(record) = read_live_record(name) else {
        exn::bail!(CliError::invalid_arg(format!(
            "Local Flock '{name}' is not running"
        )));
    };
    let admin = config::read_token(&record.admin_token_file)?;
    let remote = Remote::from_target(&CoordinatorTarget {
        endpoint: record.endpoint.clone(),
        token: Some(admin),
    })?;
    let plan = remote
        .call_on(
            Method::GET,
            "/api/v1/autoscaler/plan",
            None,
            Some(&record.coordinator_id),
        )
        .await?;
    let workers_arr = plan["workers"].as_array();
    let healthy_workers = workers_arr
        .map(|arr| {
            arr.iter()
                .filter(|w| w["state"].as_str() == Some("Healthy"))
                .count()
        })
        .unwrap_or(0);
    let desired_workers = plan["desired_workers"].as_u64().unwrap_or(0);
    if json {
        return stdout_line(format_args!(
            "{}",
            serde_json::json!({
                "name": record.name,
                "state": "Running",
                "endpoint": record.endpoint,
                "coordinator_id": record.coordinator_id,
                "pid": record.pid,
                "size": record.size,
                "cpu": record.cpu,
                "memory_bytes": record.memory_bytes,
                "max_nodes": record.max_nodes,
                "idle_secs": record.idle_secs,
                "workers": healthy_workers,
                "desired_workers": desired_workers,
                "nodes": healthy_workers + 1,
            })
        ));
    }
    stdout_line(format_args!(
        "Flock '{}': Running at {} (coordinator {}, nodes {}/{}, healthy workers {}, desired {}, size {}, idle {}s)",
        record.name,
        record.endpoint,
        record.coordinator_id,
        healthy_workers + 1,
        record.max_nodes,
        healthy_workers,
        desired_workers,
        record.size,
        record.idle_secs
    ))
}

async fn stop_flock(name: &str, json: bool) -> exn::Result<(), CliError> {
    validate_name(name)?;
    let dir = flock_dir(name);
    let Some(record) = read_live_record(name) else {
        exn::bail!(CliError::invalid_arg(format!(
            "Local Flock '{name}' is not running"
        )));
    };
    write_private_file(&dir.join("stop"), "stop\n")?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while endpoint_reachable(&record.endpoint) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let _ = fs::remove_dir_all(&dir);
    if json {
        return stdout_line(format_args!(
            "{}",
            serde_json::json!({
                "name": name,
                "state": "Stopped",
                "coordinator_id": record.coordinator_id,
            })
        ));
    }
    stdout_line(format_args!("Stopped local Flock '{name}'."))
}

async fn wait_for_stop_file(path: &Path) {
    loop {
        if path.exists() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn serve_internal(
    name: String,
    size_label: String,
    max_nodes: usize,
    idle_secs: u64,
    state_dir: PathBuf,
    workspace_path: Option<String>,
) -> exn::Result<(), CliError> {
    let result = serve_internal_inner(
        name,
        size_label,
        max_nodes,
        idle_secs,
        &state_dir,
        workspace_path,
    )
    .await;
    if let Err(ref err) = result {
        let _ = fs::write(state_dir.join("startup.err"), err.to_string());
    } else {
        let _ = fs::remove_dir_all(&state_dir);
    }
    result
}

async fn serve_internal_inner(
    name: String,
    size_label: String,
    max_nodes: usize,
    idle_secs: u64,
    state_dir: &Path,
    workspace_path: Option<String>,
) -> exn::Result<(), CliError> {
    let spec = LocalConfig::resolve(&FlockArgs {
        size: Some(size_label.clone()),
        max_nodes: std::num::NonZeroUsize::new(max_nodes),
    })?
    .expect("size is set");
    let workspace =
        crate::workspace::load(workspace_path.as_deref(), WorkspacePosture::TrustedHost).await?;
    let reader = generate_dev_token().map_err(CliError::from_io)?;
    let admin = generate_dev_token().map_err(CliError::from_io)?;
    let secret = generate_dev_token().map_err(CliError::from_io)?;
    let mut tokens = StaticTokens::default();
    tokens
        .add(
            &reader,
            Principal {
                subject: "reader".into(),
                scopes: ["query:read".to_owned()].into(),
                ..Principal::operator()
            },
        )
        .map_err(CliError::from_io)?;
    tokens
        .add(
            &admin,
            Principal {
                subject: "operator".into(),
                scopes: ["cluster:admin".to_owned()].into(),
                ..Principal::operator()
            },
        )
        .map_err(CliError::from_io)?;

    let scratch_dir = state_dir.join("scratch");
    let spill_dir = scratch_dir.join("spill");
    create_private_dir(&spill_dir)?;

    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        num_threads: spec.size.cpu,
        memory_limit_bytes: Some(spec.size.memory_bytes),
        spill_dir: Some(spill_dir.clone()),
        ..Default::default()
    })
    .with_job_store(
        Arc::new(goose_control::MemoryJobStore::new(200)),
        goose_control::JobOptions {
            authenticator: Some(goose_control::jobs::Authenticator::Static(tokens)),
            cluster_auth: Some(
                goose_control::BearerToken::new(secret.clone()).map_err(CliError::from_control)?,
            ),
            scratch_dir: Some(scratch_dir),
            ..Default::default()
        },
    )
    .map_err(CliError::from_control)?;
    crate::serve::reload_workspace_blocking(control.clone(), None, workspace).await?;

    let server = HttpControlServer::bind("127.0.0.1:0", control.clone())
        .await
        .map_err(CliError::from_control)?;
    let endpoint = format!("http://{}", server.local_addr());
    control.set_coordinator_http_url(endpoint.clone());

    let workers = LocalWorkers {
        control: control.clone(),
        auth: RpcAuthToken::new(secret),
        size: spec.size,
        spill_dir,
        workers: Mutex::default(),
    };
    let _pool = control
        .cluster
        .start_pool(
            goose_control::PoolConfig {
                max_workers: spec.max_nodes - 1,
                idle_ttl_secs: idle_secs,
                prewarm_enabled: false,
                ..Default::default()
            },
            endpoint.clone(),
            Box::new(LocalProvisioner(Arc::new(workers))),
        )
        .map_err(CliError::from_control)?;

    let reader_token_file = state_dir.join("reader.token");
    let admin_token_file = state_dir.join("admin.token");
    write_private_file(&reader_token_file, &reader)?;
    write_private_file(&admin_token_file, &admin)?;

    let (shutdown, guard) = asyncband::shutdown::new();
    let watch = guard.watch();
    let server_task = tokio::spawn(server.serve(watch));

    let record = FlockRecord {
        name,
        endpoint,
        coordinator_id: control.jobs.coordinator_id().to_owned(),
        pid: std::process::id(),
        size: size_label,
        cpu: spec.size.cpu,
        memory_bytes: spec.size.memory_bytes,
        max_nodes: spec.max_nodes,
        idle_secs,
        reader_token_file,
        admin_token_file,
    };
    let tmp_state = state_dir.join("state.json.tmp");
    let state_path = state_dir.join("state.json");
    write_private_file(
        &tmp_state,
        &serde_json::to_string(&record).expect("flock record serializes"),
    )?;
    fs::rename(&tmp_state, &state_path).map_err(CliError::from_output)?;

    // Ignore SIGHUP so closing the spawning shell or PTY does not stop the background Flock.
    #[cfg(unix)]
    let _hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();

    let stop_file = state_dir.join("stop");
    tokio::select! {
        _ = crate::platform::wait_for_shutdown_signal() => {}
        _ = crate::serve::wait_for_coordinator_idle(Some(idle_secs), control.clone()) => {}
        _ = wait_for_stop_file(&stop_file) => {}
    }

    shutdown.request_shutdown();
    server_task
        .await
        .map_err(|e| CliError::internal(format!("Local Flock server failed: {e}")))?
        .map_err(CliError::from_control)?;
    Ok(())
}
