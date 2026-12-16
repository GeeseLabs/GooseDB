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

use api::workspace::*;
use goose_cli::test_utils as api;
use goose_io::workspace::TrustPosture as WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;

#[test]
fn dot_commands_match_without_regard_to_case() {
    let posture = WorkspacePosture::TrustedHost;
    let current = parse_text("[defaults]\ntimezone=\"UTC\"", posture.clone()).unwrap();
    let baseline = WorkspaceSpec::default();
    let run = |command: &str| {
        let mut layers = SessionSettings::default();
        let mut out = Vec::new();
        let mut applied = false;
        let handled = edit(
            command,
            &current,
            &baseline,
            &mut layers,
            posture.clone(),
            &mut out,
            |_| {
                applied = true;
                Ok(())
            },
        );
        handled.map(|handled| (handled, String::from_utf8(out).unwrap(), applied))
    };
    for command in [".SETTINGS", ".Settings timezone", ".settings;"] {
        let (handled, out, applied) = run(command).unwrap();
        assert!(handled && !applied, "{command}");
        assert!(out.starts_with("timezone = "), "{command}: {out}");
    }
    for command in [".WORKSPACE", ".Workspace SHOW", ".workspace show;"] {
        let (handled, out, applied) = run(command).unwrap();
        assert!(handled && !applied, "{command}");
        assert!(out.contains("timezone"), "{command}: {out}");
    }
    let (handled, out, applied) = run(".workspace RESET").unwrap();
    assert!(handled && applied && out.is_empty());
    for command in [
        ".workspace load",
        ".workspace reset now",
        ".workspace show all",
    ] {
        let error = run(command).unwrap_err();
        assert!(
            error.message.starts_with("Expected .workspace"),
            "{command}"
        );
    }
    assert!(!run(".settingsx").unwrap().0);
}

#[test]
fn bootstrap_credentials_are_scoped_to_a_trusted_remote_workspace() {
    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_WORKSPACE_AUTH_FILE", "/etc/goose/bootstrap.goose")
        .host_file(
            "/etc/goose/bootstrap.goose",
            r#"[auth.bootstrap]
type="s3"
scope="s3://config/workspaces"
access_key_id={literal="fixture-id"}
secret_access_key={literal="fixture-key"}"#,
        )
        .build();
    let _guard = host.enter();
    let uri = "s3://config/workspaces/production";
    let credentials = remote_script_credentials(uri, WorkspacePosture::TrustedHost).unwrap();
    assert_eq!(
        credentials.for_location_now(uri).unwrap().config["s3.access-key-id"],
        "fixture-id"
    );
    assert!(
        remote_script_credentials("s3://other/workspaces/file", WorkspacePosture::TrustedHost)
            .is_err()
    );
    assert!(
        remote_script_credentials(uri, WorkspacePosture::RemoteUntrusted)
            .unwrap()
            .for_location_now(uri)
            .is_none()
    );
}
