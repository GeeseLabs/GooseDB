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

/// Half-open row range for a zero-based shard.
pub fn shard_row_range(shard: usize, shards: usize, rows: usize) -> (usize, usize) {
    let partition = |i| ((i as u128 * rows as u128) / shards as u128) as usize;
    (partition(shard), partition(shard + 1))
}
