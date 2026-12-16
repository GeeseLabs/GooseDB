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

//! Portable metadata and column encodings for native Goose files.

pub mod catalog;
pub mod codec;
pub mod encoding;
pub mod file;
pub mod fsst;
pub mod paged;
pub mod predicate;
pub mod schema;
pub mod skip_index;
pub mod stripe;

use std::io;

pub use catalog::ColumnStats;
pub use catalog::EncoderProfile;
pub use catalog::WriteOptions;
pub use goose_vector::IoError;

pub const MAGIC: &[u8; 8] = b"GOOSEDB1";

fn io_error(e: io::Error) -> IoError {
    if let Some(cause) = e.get_ref().and_then(|e| e.downcast_ref::<IoError>()) {
        return cause.clone();
    }
    match e.kind() {
        io::ErrorKind::NotFound => IoError::table_not_found(format!("Goose file: {e}")),
        io::ErrorKind::PermissionDenied => IoError::auth_required(format!("Goose file: {e}")),
        _ => IoError::transport(format!("Goose file: {e}")),
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod test_utils {
    pub fn decode_fsst(
        table: &crate::fsst::FsstTable,
        encoded: &[u8],
        dst: &mut Vec<u8>,
    ) -> exn::Result<(usize, u64), crate::IoError> {
        table.decode_into_padded(encoded, dst, 0)
    }

    pub use crate::paged::test_utils::*;
    pub use crate::stripe::test_utils::*;
    pub const MAX_BLOOM_KEYS: usize = crate::skip_index::MAX_BLOOM_KEYS;
}
