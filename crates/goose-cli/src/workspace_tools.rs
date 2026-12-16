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
use std::io::{self};
use std::path::PathBuf;

use clap::Args;
use clap::Subcommand;
use clap::ValueEnum;
use goose_io::workspace::TrustPosture;
use goose_io::workspace::WorkspaceFormat;
use goose_io::workspace::{self};
use serde_json::json;

use crate::error::CliError;

#[derive(Debug, Subcommand)]
pub enum Tools {
    /// Create a starter Goosefile without overwriting existing files
    Init {
        #[arg(default_value = "Goosefile.toml")]
        file: PathBuf,
    },
    /// Check declarations without materializing credentials
    Check(Inspect),
    /// Print a redacted workspace
    Plan(Inspect),
    /// Compare two resolved workspaces
    Diff {
        old: PathBuf,
        new: PathBuf,
        #[arg(long)]
        profile: Option<String>,
    },
    /// Print the JSON schema
    Schema,
}

#[derive(Debug, Args)]
pub struct Inspect {
    file: Option<PathBuf>,
    #[arg(long)]
    profile: Option<String>,
    #[arg(long, value_enum, default_value = "trusted")]
    posture: Posture,
    #[arg(long, value_enum, default_value = "text")]
    format: Format,
}
#[derive(Debug, Clone, Copy, ValueEnum)]
enum Posture {
    Trusted,
    Remote,
}
#[derive(Debug, Clone, Copy, ValueEnum)]
enum Format {
    Text,
    Json,
}

fn execute(args: &Tools) -> exn::Result<String, CliError> {
    match args {
        Tools::Init { file } => {
            crate::workspace::init(file)?;
            Ok(format!("Created {}", file.display()))
        }
        Tools::Schema => serde_json::to_string_pretty(&workspace::json_schema())
            .map_err(|_| CliError::internal("Cannot render schema").into()),
        Tools::Diff { old, new, profile } => {
            let read = |path: &PathBuf| {
                workspace::load_from_path(path, profile.as_deref(), TrustPosture::TrustedHost)
                    .map_err(CliError::from_io)
            };
            Ok(workspace::diff(&read(old)?.spec, &read(new)?.spec).to_string())
        }
        Tools::Plan(opts) | Tools::Check(opts) => {
            let path = match &opts.file {
                Some(p) => p.clone(),
                None => workspace::discover_in_dir(".")
                    .map_err(CliError::from_io)?
                    .ok_or_else(|| CliError::invalid_arg("No Goosefile found"))?,
            };
            let posture = match opts.posture {
                Posture::Trusted => TrustPosture::TrustedHost,
                Posture::Remote => TrustPosture::RemoteUntrusted,
            };
            let loaded = workspace::load_from_path(&path, opts.profile.as_deref(), posture)
                .map_err(CliError::from_io)?;
            if matches!(args, Tools::Check(_)) {
                return Ok(match opts.format {
                    Format::Text => format!("{}: OK", path.display()),
                    Format::Json => json!({"file":path,"valid":true,"diagnostics":[]}).to_string(),
                });
            }
            let format = match opts.format {
                Format::Json => WorkspaceFormat::Json,
                Format::Text => WorkspaceFormat::Toml,
            };
            workspace::to_string(&loaded.spec.redacted(), format).map_err(CliError::from_io)
        }
    }
}

pub fn run(args: &Tools) -> i32 {
    let (output, status) = match execute(args) {
        Ok(text) => (text, 0),
        Err(e) => {
            if let Tools::Check(opts) | Tools::Plan(opts) = args
                && matches!(opts.format, Format::Json)
            {
                (
                    json!({"file":opts.file,"valid":false,"diagnostics":[{"message":e.message}]})
                        .to_string(),
                    1,
                )
            } else {
                let _ = writeln!(io::stderr().lock(), "{}", e.message);
                return 1;
            }
        }
    };
    match writeln!(io::stdout().lock(), "{}", output.trim_end()) {
        Err(e) if e.kind() != io::ErrorKind::BrokenPipe => 2,
        _ => status,
    }
}
