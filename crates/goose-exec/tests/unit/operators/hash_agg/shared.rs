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

use goose_exec::memory_pool::MemoryPool;
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::test_utils::operators::hash_agg::shared::*;
use goose_exec::test_utils::operators::hash_agg::table::I64AggTable;
use goose_ir::DataType;
use goose_vector::Vector;

#[test]
fn scatter_scratch_and_consumed_pieces_release_their_driver_charge() {
    let pool = MemoryPool::unbounded();
    let mut charge = MemoryReservation::new(Some(pool.clone()), "RadixDriver");
    let saved = SavedLocal::I64(vec![I64AggTable::with_config(
        &DataType::Int64,
        Arc::default(),
        16,
    )]);
    let mut stage = DriverRadixStage::new(saved, 0, &[DataType::Int64], &[], false, 2);
    let data = (0..256)
        .map(goose_ir::ScalarValue::Int64)
        .collect::<Vec<_>>();
    let keys = Vector::from_scalars(&DataType::Int64, &data).unwrap();
    stage.hash_buf.resize(keys.len(), 0);
    goose_function::hash_vector(&keys, &mut stage.hash_buf, false);
    stage.scatter_batch(&[keys], &[], &[], data.len()).unwrap();
    charge.try_grow(stage.approx_memory_bytes()).unwrap();
    let phase_one = pool.reserved_bytes();
    stage.finish_ingest(&mut charge).unwrap();
    let phase_two = pool.reserved_bytes();
    assert!(phase_two < phase_one);
    let pieces = stage.into_pieces().collect::<Vec<_>>();
    assert_eq!(pieces.len(), 2);
    assert_eq!(pool.reserved_bytes(), phase_two);
    for (_, piece) in pieces {
        let live = pool.reserved_bytes();
        let bytes = piece.part.allocated_bytes();
        assert!(bytes > 0);
        drop(piece);
        assert_eq!(pool.reserved_bytes(), live - bytes);
    }
    assert_eq!(pool.reserved_bytes(), charge.bytes());
    drop(charge);
    assert_eq!(pool.reserved_bytes(), 0);
}
