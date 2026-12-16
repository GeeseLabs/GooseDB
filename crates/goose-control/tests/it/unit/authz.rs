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

use std::sync::Arc;

use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::authz::*;
use goose_io::auth::Principal;
use goose_io::workspace::WorkspaceSpec;

#[test]
fn custom_policy_filters_catalog_and_checks_sources_and_sinks() {
    struct Policy;
    impl TableAuthorizer for Policy {
        fn authorize(
            &self,
            _: &Principal,
            access: TableAccess,
            resource: &TableResource<'_>,
        ) -> exn::Result<(), ControlError> {
            let denied = match access {
                TableAccess::Show | TableAccess::Select => {
                    resource.table_name == "sample.tpch.orders"
                }
                TableAccess::Write => resource.location == Some("s3://corp/out.parquet"),
            };
            if denied {
                exn::bail!(ControlError::access_denied("Denied by test policy"));
            }
            Ok(())
        }
    }
    let control = ControlPlane::new(Default::default())
        .with_table_authorizer(Arc::new(Policy))
        .session_overlay();
    let view = control.catalog_view();
    let sample = &view.catalogs["sample"];
    assert!(sample.iter().any(|name| name == "sample.tpch.customer"));
    assert!(!sample.iter().any(|name| name == "sample.tpch.orders"));
    for sql in [
        "SELECT * FROM sample.tpch.orders",
        "COPY (SELECT 1 AS id) TO 's3://corp/out.parquet'",
    ] {
        let err = control.describe_sql_schema(sql).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::AccessDenied, "{sql}: {err}");
    }
}

#[test]
fn role_checks_apply_to_every_matching_root_and_respect_component_boundaries() {
    let control = ControlPlane::new(Default::default());
    let spec = WorkspaceSpec::parse(
        r#"[catalogs.finance]
type="directory"
uri="s3://corp/finance"
allow_roles=["analyst"]
write_roles=["writer"]
read_only=false
[catalogs.audits]
type="directory"
uri="s3://corp/finance/audits"
allow_roles=["auditor"]
read_only=false
[catalogs.exports]
type="directory"
uri="s3://corp/exports"
write_roles=["writer"]
read_only=false"#,
    )
    .unwrap();
    control.reload_workspace(None, Some(&spec)).unwrap();
    let policy = control.table_policy_for_test();
    let permits = |roles: &[&str], access, path: &str| {
        let mut principal = Principal::operator();
        principal.scopes.remove("cluster:admin");
        principal.roles = roles.iter().map(|r| r.to_string()).collect();
        policy
            .authorize(
                &principal,
                access,
                &TableResource {
                    table_name: "t",
                    mount_alias: None,
                    location: Some(path),
                },
            )
            .is_ok()
    };
    let root = "s3://corp/finance";
    for access in [TableAccess::Select, TableAccess::Show] {
        assert!(permits(&["writer"], access, root));
        assert!(permits(&["analyst"], access, root));
        assert!(!permits(&[], access, "s3://corp/finance/ledger"));
        assert!(!permits(&[], access, "s3://corp/*/ledger.parquet"));
        assert!(permits(&[], access, "s3://corp/finance_public"));
        assert!(permits(&[], access, "s3://corp/exports"));
    }
    assert!(!permits(&["analyst"], TableAccess::Write, root));
    assert!(permits(&["writer"], TableAccess::Write, root));
    assert!(!permits(&[], TableAccess::Write, "s3://corp/exports"));
    assert!(!permits(
        &["writer"],
        TableAccess::Write,
        "s3://corp/finance/audits"
    ));
    assert!(permits(
        &["writer", "auditor"],
        TableAccess::Write,
        "s3://corp/finance/audits"
    ));
    assert!(
        policy
            .authorize(
                &Principal::operator(),
                TableAccess::Write,
                &TableResource {
                    table_name: "t",
                    mount_alias: Some("finance"),
                    location: None
                }
            )
            .is_ok()
    );
}
