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

use goose_io::IoError;
use goose_io::secrets::SecretSpec;
use goose_io::workspace::AuthMode;
use goose_io::workspace_v2::AuthSpec;
use goose_io::workspace_v2::SecretValue;
use goose_io::workspace_v2::TrustPosture;
use goose_io::workspace_v2::WorkspaceSpec;
use goose_ir::GlobalContext;

fn resolve(value: &SecretValue, posture: &TrustPosture) -> exn::Result<String, IoError> {
    let host = GlobalContext::current();
    match value {
        SecretValue::Literal(value) => Ok(value.clone()),
        _ if *posture != TrustPosture::TrustedHost => {
            exn::bail!(IoError::access_denied("Host credentials require trust"))
        }
        SecretValue::Env(key) => host
            .env_var(key)
            .ok_or_else(|| IoError::auth_required("Missing workspace environment variable").into()),
        SecretValue::File(path) => host
            .read_host_to_string(path)
            .map(|value| value.trim_end_matches(['\r', '\n']).to_owned())
            .map_err(|_| IoError::auth_required("Cannot read workspace credential file").into()),
    }
}

pub(super) fn compile(
    name: &str,
    auth: &AuthSpec,
    posture: &TrustPosture,
) -> exn::Result<Option<SecretSpec>, IoError> {
    let mut props = BTreeMap::<&str, String>::new();
    let mut put = |key, value: &Option<String>| {
        if let Some(value) = value {
            props.insert(key, value.clone());
        }
    };
    let kind = match auth {
        AuthSpec::S3 {
            region,
            endpoint,
            url_style,
            access_key_id,
            secret_access_key,
            session_token,
            scope,
        } => {
            put("region", region);
            put("endpoint", endpoint);
            put("url_style", url_style);
            put("scope", scope);
            props.insert("key_id", resolve(access_key_id, posture)?);
            props.insert("secret", resolve(secret_access_key, posture)?);
            if let Some(token) = session_token {
                props.insert("session_token", resolve(token, posture)?);
            }
            "s3"
        }
        AuthSpec::AwsChain {
            profile,
            region,
            endpoint,
            scope,
        } => {
            if *posture != TrustPosture::TrustedHost {
                exn::bail!(IoError::access_denied("AWS credentials require trust"));
            }
            let identity = goose_io::aws_credentials::resolve_aws_credentials(profile.as_deref())?;
            put("region", &region.clone().or(identity.region));
            put("endpoint", endpoint);
            put("scope", scope);
            put("session_token", &identity.session_token);
            props.insert("key_id", identity.access_key_id);
            props.insert("secret", identity.secret_access_key);
            "s3"
        }
        AuthSpec::Gcs {
            credential_file,
            token,
            scope,
        } => {
            put("scope", scope);
            if let Some(path) = credential_file {
                props.insert(
                    "credential_path",
                    path.to_str()
                        .ok_or_else(|| IoError::invalid_sql("Invalid credential path"))?
                        .to_owned(),
                );
            }
            if let Some(token) = token {
                props.insert("token", resolve(token, posture)?);
            }
            "gcs"
        }
        AuthSpec::Azure {
            account_name,
            endpoint,
            sas_token,
            access_key,
            scope,
        } => {
            put("scope", scope);
            put("endpoint", endpoint);
            props.insert("account_name", account_name.clone());
            if let Some(token) = sas_token {
                props.insert("sas_token", resolve(token, posture)?);
            }
            if let Some(key) = access_key {
                props.insert("secret", resolve(key, posture)?);
            }
            "azure"
        }
        AuthSpec::Bearer { token } => {
            props.insert("token", resolve(token, posture)?);
            "bearer"
        }
        AuthSpec::OAuth2 {
            token_url,
            client_id,
            client_secret,
            audience,
            scope,
        } => {
            put("audience", audience);
            put("oauth2_scope", scope);
            props.insert("token_url", token_url.clone());
            props.insert("client_id", resolve(client_id, posture)?);
            props.insert("client_secret", resolve(client_secret, posture)?);
            "oauth2"
        }
        AuthSpec::OidcSts { .. } | AuthSpec::Passthrough { .. } => return Ok(None),
    };
    props.insert("type", kind.into());
    let secret = SecretSpec::new(name, props.into_iter().map(|(k, v)| (k.to_owned(), v)))?;
    Ok(Some(if *posture == TrustPosture::TrustedHost {
        secret
    } else {
        secret.confined()?
    }))
}

/// Delegated grants belong to the resource and are resolved with the current caller.
pub(super) fn attach(
    kind: &str,
    uri: &str,
    props: &mut BTreeMap<String, String>,
    delegation: &mut BTreeMap<String, String>,
    spec: &WorkspaceSpec,
    auth: Option<&str>,
) -> exn::Result<Option<AuthMode>, IoError> {
    let Some(name) = auth.filter(|n| *n != "none") else {
        return Ok(None);
    };
    let auth = &spec.auth[name];
    let mut put = |key: &str, value: Option<&String>| {
        if let Some(value) = value {
            delegation.insert(key.into(), value.clone());
        }
    };
    let mode = match auth {
        AuthSpec::OidcSts {
            role_arn,
            region,
            sts_endpoint,
            role_session_name,
            session_policy,
            scope,
        } => {
            if kind == "iceberg_rest"
                || scope
                    .as_ref()
                    .is_some_and(|root| !super::super::location_within_directory(root, uri))
            {
                exn::bail!(IoError::access_denied("Invalid delegated storage scope"));
            }
            put("role_arn", Some(role_arn));
            put("region", Some(region));
            put("sts_endpoint", sts_endpoint.as_ref());
            put("role_session_name", role_session_name.as_ref());
            put("session_policy", session_policy.as_ref());
            AuthMode::OidcSts
        }
        AuthSpec::Passthrough {
            token_exchange_uri,
            audience,
            scope,
        } => {
            put("token_exchange_uri", token_exchange_uri.as_ref());
            put("audience", audience.as_ref());
            put("scope", scope.as_ref());
            AuthMode::Passthrough
        }
        _ => {
            if (kind == "iceberg_rest")
                != matches!(auth, AuthSpec::Bearer { .. } | AuthSpec::OAuth2 { .. })
            {
                exn::bail!(IoError::invalid_sql(
                    "Incompatible workspace authentication"
                ));
            }
            props.insert("secret".into(), name.to_owned());
            return Ok(None);
        }
    };
    Ok(Some(mode))
}
