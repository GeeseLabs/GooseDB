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

use goose_io::credentials::*;
use goose_io::test_utils::credentials::*;

#[test]
fn scoped_s3_operator_key_matches_existing_cache_format() {
    let grant: ScopedGrant = serde_json::from_str(
        r#"{"prefix":"s3://fixture/data","config":{"s3.secret-access-key":"fixture-secret","s3.access-key-id":"fixture-id"}}"#,
    )
    .unwrap();
    let encoded = b"s3://fixture/data\0s3.access-key-id\x01fixture-id\0s3.secret-access-key\x01fixture-secret";
    let digest = blake3::hash(encoded);
    assert_eq!(
        grant_fingerprint(&grant),
        u64::from_le_bytes(digest.as_bytes()[..8].try_into().unwrap())
    );
}

#[test]
fn re_deriving_the_flag_keeps_the_rest_of_the_credentials() {
    let policy = goose_io::LocationPolicy::confined(Vec::new());
    let credentials = StorageCredentials::default().with_location_policy(policy.clone());
    let derived = local_session_credentials_from(credentials, WorkspacePosture::TrustedHost);
    assert_eq!(derived.location_policy().http, policy.http);
    assert!(derived.aws_workload().is_none());
}
