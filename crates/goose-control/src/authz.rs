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

use goose_dataframe::RuntimeContext;
use goose_dataframe::context::location_within_directory as within;
use goose_io::auth::Principal;
use goose_io::workspace::WorkspaceSpec;

use crate::ControlError;
use crate::ControlPlane;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableAccess {
    Show,
    Select,
    Write,
}

pub struct TableResource<'a> {
    pub table_name: &'a str,
    pub mount_alias: Option<&'a str>,
    pub location: Option<&'a str>,
}

pub trait TableAuthorizer: Send + Sync {
    fn authorize(
        &self,
        principal: &Principal,
        access: TableAccess,
        resource: &TableResource<'_>,
    ) -> exn::Result<(), ControlError>;
}

/// Apply every matching server mount, including overlapping roots and aliases
/// shadowed by a per-job workspace. Never take grants from the overlay.
pub struct MountRoleAuthorizer {
    runtime: Arc<RuntimeContext>,
}

impl MountRoleAuthorizer {
    pub fn new(runtime: Arc<RuntimeContext>) -> Self {
        Self { runtime }
    }
}

pub(super) fn matches_location(root: &str, location: &str) -> bool {
    if within(root, location) {
        return true;
    }
    if goose_io::contains_glob(location) {
        let base = goose_io::glob_hive::split_glob_root(location).0;
        return within(root, &base) || within(&base, root);
    }
    false
}

impl TableAuthorizer for MountRoleAuthorizer {
    fn authorize(
        &self,
        principal: &Principal,
        access: TableAccess,
        resource: &TableResource<'_>,
    ) -> exn::Result<(), ControlError> {
        if principal.scopes.contains("cluster:admin") {
            return Ok(());
        }
        let intersects = |roles: &[String]| principal.roles.iter().any(|r| roles.contains(r));
        for mount in self.runtime.mounts().iter() {
            let allowed = match access {
                TableAccess::Show | TableAccess::Select => {
                    mount.allow_roles.is_empty()
                        || intersects(&mount.allow_roles)
                        || intersects(&mount.write_roles)
                }
                TableAccess::Write if !mount.write_roles.is_empty() => {
                    intersects(&mount.write_roles)
                }
                TableAccess::Write => {
                    mount.allow_roles.is_empty() || intersects(&mount.allow_roles)
                }
            };
            if !allowed
                && (resource.mount_alias == Some(mount.alias.as_str())
                    || resource
                        .location
                        .is_some_and(|path| matches_location(&mount.source, path)))
            {
                exn::bail!(ControlError::access_denied("Mount role required"));
            }
        }
        Ok(())
    }
}

impl ControlPlane {
    /// Replaces the default mount role policy. Server and mount read-only checks still apply.
    pub fn with_table_authorizer(mut self, authorizer: Arc<dyn TableAuthorizer>) -> Self {
        self.table_authorizer = Some(authorizer);
        self
    }

    pub(super) fn operator_runtime(&self) -> Arc<RuntimeContext> {
        self.operator_runtime
            .clone()
            .unwrap_or_else(|| self.baseline().runtime.clone())
    }

    pub(super) fn has_table_policy(&self) -> bool {
        self.table_authorizer.is_some()
            || self
                .operator_runtime()
                .mounts()
                .iter()
                .any(|m| !m.allow_roles.is_empty() || !m.write_roles.is_empty())
    }

    pub(super) fn table_policy(&self) -> Arc<dyn TableAuthorizer> {
        self.table_authorizer
            .clone()
            .unwrap_or_else(|| Arc::new(MountRoleAuthorizer::new(self.operator_runtime())))
    }

    pub(super) fn authorize_table(
        &self,
        access: TableAccess,
        name: &str,
        alias: Option<&str>,
        location: Option<&str>,
    ) -> exn::Result<(), ControlError> {
        if access == TableAccess::Write
            && alias.is_some_and(|a| {
                self.operator_runtime()
                    .mounts()
                    .get(a)
                    .is_some_and(|m| m.read_only)
            })
        {
            exn::bail!(ControlError::access_denied(
                "Cannot write into a read-only mount"
            ));
        }
        let resource = TableResource {
            table_name: name,
            mount_alias: alias,
            location,
        };
        match &self.table_authorizer {
            Some(policy) => policy.authorize(&self.principal, access, &resource),
            None => MountRoleAuthorizer::new(self.operator_runtime()).authorize(
                &self.principal,
                access,
                &resource,
            ),
        }
    }

    pub(super) fn authorize_workspace(
        &self,
        spec: &WorkspaceSpec,
    ) -> exn::Result<(), ControlError> {
        if spec == &WorkspaceSpec::default() {
            return Ok(());
        }
        self.authorize_workspace_override()
    }

    pub(super) fn authorize_workspace_override(&self) -> exn::Result<(), ControlError> {
        if self.jobs.options.read_only {
            exn::bail!(ControlError::access_denied(
                "Server is running in read-only mode; workspace overrides are disabled"
            ));
        }
        if !self.principal.scopes.contains("workspace:override") {
            exn::bail!(ControlError::access_denied(
                "Workspace changes require workspace:override"
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use goose_io::workspace::WorkspaceParseMode;
    use goose_io::workspace::WorkspacePosture;

    use super::*;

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
            assert_eq!(
                err.code,
                goose_common::ErrorCode::AccessDenied,
                "{sql}: {err}"
            );
        }
    }

    #[test]
    fn role_checks_apply_to_every_matching_root_and_respect_component_boundaries() {
        let control = ControlPlane::new(Default::default());
        let spec = WorkspaceSpec::parse(r#"
            mount finance directory "s3://corp/finance" { allow_roles = "analyst" write_roles = ["writer"] }
            mount audits directory "s3://corp/finance/audits" { allow_roles = "auditor" }
            mount exports directory "s3://corp/exports" { write_roles = "writer" }
        "#, WorkspaceParseMode::File, WorkspacePosture::TrustedHost).unwrap();
        control.reload_workspace(None, Some(&spec)).unwrap();
        let policy = control.table_policy();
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
}
