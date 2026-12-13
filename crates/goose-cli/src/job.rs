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

use std::io;
use std::io::IsTerminal;
use std::io::Write;

use reqwest::Method;

use crate::cli::JobArgs;
use crate::cli::JobCommand;
use crate::cli::SqlOptions;
use crate::client::JobRef;
use crate::client::Remote;
use crate::config::client::ClientSettings;
use crate::error::CliError;
use crate::repl::ReplSettings;

pub(crate) async fn run(args: JobArgs) -> exn::Result<(), CliError> {
    let format = match &args.operation {
        JobCommand::Result { format, .. } | JobCommand::Preview { format, .. } => *format,
        _ => None,
    };
    let coordinator = args.coordinator_id;
    let opts = SqlOptions {
        remote: args.remote,
        format,
        ..Default::default()
    };
    let client = ClientSettings::resolve(&opts, false, false)?;
    let target = client.target()?.ok_or_else(|| {
        CliError::invalid_arg(
            "Job commands require a coordinator. Select --endpoint or --connection.",
        )
    })?;
    let remote = Remote::from_target(&target)?;
    let mut record = match args.operation {
        JobCommand::Ls => remote.call(Method::GET, "/api/v1/jobs", None).await?,
        JobCommand::Show { id } => {
            remote
                .call_on(
                    Method::GET,
                    &format!("/api/v1/jobs/{id}"),
                    None,
                    coordinator.as_deref(),
                )
                .await?
        }
        JobCommand::Wait { id } => {
            remote
                .wait(&JobRef { id, coordinator }, client.editor.color)
                .await?
        }
        JobCommand::Cancel { id } => {
            remote
                .call_on(
                    Method::DELETE,
                    &format!("/api/v1/jobs/{id}"),
                    None,
                    coordinator.as_deref(),
                )
                .await?
        }
        JobCommand::Result { id, .. } => {
            let mut settings = ReplSettings::new(client.format, false, false, false);
            settings.render.terminal = io::stdout().is_terminal();
            settings.timer = client.timing;
            let mut out = io::BufWriter::new(io::stdout());
            let elapsed = remote
                .render_waited_job(&JobRef { id, coordinator }, None, &settings, &mut out)
                .await?;
            out.flush().map_err(CliError::from_output)?;
            return settings.report_time(elapsed);
        }
        JobCommand::Preview {
            id, limit, offset, ..
        } => {
            let mut settings = ReplSettings::new(client.format, false, false, false);
            settings.render.terminal = io::stdout().is_terminal();
            settings.timer = client.timing;
            let mut out = io::BufWriter::new(io::stdout());
            let elapsed = remote
                .render_preview(
                    &JobRef { id, coordinator },
                    offset,
                    limit,
                    &settings,
                    &mut out,
                )
                .await?;
            out.flush().map_err(CliError::from_output)?;
            return settings.report_time(elapsed);
        }
    };
    if !args.verbose {
        compact_job_json(&mut record);
    }
    crate::output::stdout_line(format_args!("{record}"))
}

fn strip_verbose_fields(obj: &mut serde_json::Map<String, serde_json::Value>) {
    obj.remove("logical_plan");
    obj.remove("optimized_plan");
    obj.remove("physical_plan");
    obj.remove("profile");
}

fn compact_job_json(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            if let Some(serde_json::Value::Array(jobs)) = map.get_mut("jobs") {
                for job in jobs {
                    if let serde_json::Value::Object(job_map) = job {
                        strip_verbose_fields(job_map);
                    }
                }
            } else {
                strip_verbose_fields(map);
            }
        }
        serde_json::Value::Array(jobs) => {
            for job in jobs {
                if let serde_json::Value::Object(job_map) = job {
                    strip_verbose_fields(job_map);
                }
            }
        }
        _ => {}
    }
}
