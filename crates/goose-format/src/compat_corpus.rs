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

//! Read the frozen catalogs without a filesystem or a storage client.
use bytes::Bytes;

use crate::ROOT_BYTES;
use crate::Root;
use crate::VERSION;
use crate::catalog::FOOTER;
use crate::catalog::RootDecode;
use crate::catalog::read_catalog;

#[test]
fn frozen_snapshots_and_delta_chains() {
    for file in [
        include_bytes!("../tests/fixtures/goose_compat/v2_all_types.goose").as_slice(),
        include_bytes!("../tests/fixtures/goose_compat/v2_catalog_lifecycle.goose").as_slice(),
        include_bytes!("../tests/fixtures/goose_compat/v2_checkpoint_lz4_catalog.goose").as_slice(),
        include_bytes!("../tests/fixtures/goose_compat/v2_encodings_codecs.goose").as_slice(),
        include_bytes!("../tests/fixtures/goose_compat/v2_sub_blocks.goose").as_slice(),
    ] {
        let len = file.len() as u64;
        let footer = file[file.len() - ROOT_BYTES..].try_into().unwrap();
        let RootDecode::Valid(root) = Root::decode_checked(footer, FOOTER, len) else {
            panic!("invalid fixture footer")
        };
        assert_eq!(root.version, VERSION);
        let read = read_catalog(root, len, |segment| {
            let start = segment.offset as usize;
            Ok(Bytes::from_static(
                &file[start..start + segment.compressed_len as usize],
            ))
        })
        .unwrap();
        assert!(!read.catalog.tables.is_empty());
        let owned = read.catalog.materialize_owned().unwrap();
        for (name, table) in owned.tables {
            assert_eq!(
                table.total_rows,
                table.stripes.iter().map(|s| s.num_rows).sum::<u64>(),
                "{name}"
            );
        }
    }
}
