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

pub mod bloom;
pub mod page_index;

use goose_types::Schema;
use parquet::file::metadata::ParquetMetaData;

/// Metadata shared by bloom and page-index pruning for a single file.
#[derive(Clone, Copy)]
pub struct IndexFile<'a> {
    pub file_size: u64,
    pub metadata: &'a ParquetMetaData,
    pub file_schema: &'a Schema,
}
