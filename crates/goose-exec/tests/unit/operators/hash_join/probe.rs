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

use goose_exec::OperatorMetrics;
use goose_exec::test_utils::operators::hash_join::HashJoinTable;
use goose_exec::test_utils::operators::hash_join::JoinProbeScratch;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::col;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

#[test]
fn mark_matching_rows_matches_lookup_contains() {
    let build_rows = 1_024usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Int32, true),
        Field::new("k2", DataType::Int32, true),
    ]));
    let mut bk1 = Vec::with_capacity(build_rows);
    let mut bk2 = Vec::with_capacity(build_rows);
    for i in 0..build_rows as i32 {
        bk1.push(if i < 3 { 10 } else { i * 2 });
        bk2.push(if i < 3 { 20 } else { i * 2 + 1 });
    }
    let build_batch = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&bk1),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&bk2),
                nulls: None,
            }),
        ],
        build_rows,
    )
    .unwrap();
    let table = HashJoinTable::build(
        vec![build_batch],
        Arc::clone(&schema),
        &[col("k1"), col("k2")],
        JoinType::Left,
        None,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let index = table.index.as_ref().unwrap();

    let n = 256usize;
    let mut pk1 = Vec::with_capacity(n);
    let mut pk2 = Vec::with_capacity(n);
    let mut pnulls = MutableBitmap::with_capacity(n);
    for i in 0..n as i32 {
        match i % 5 {
            0 => {
                pk1.push(10);
                pk2.push(20);
                pnulls.push(true);
            }
            1 => {
                pk1.push(i * 2);
                pk2.push(i * 2 + 1);
                pnulls.push(true);
            }
            2 => {
                pk1.push(999_999);
                pk2.push(999_999);
                pnulls.push(true);
            }
            3 => {
                pk1.push(10);
                pk2.push(20);
                pnulls.push(false);
            }
            _ => {
                pk1.push((i + 500) * 2);
                pk2.push((i + 500) * 2 + 1);
                pnulls.push(true);
            }
        }
    }
    let flat = vec![
        FlatVector::Int32 {
            values: AlignedBuffer::from_slice(&pk1),
            nulls: Some(pnulls.freeze()),
        },
        FlatVector::Int32 {
            values: AlignedBuffer::from_slice(&pk2),
            nulls: None,
        },
    ];

    for use_sel in [false, true] {
        let sel = use_sel.then(|| {
            let mut bm = MutableBitmap::with_capacity(n);
            for i in 0..n {
                bm.push(i % 3 != 0);
            }
            SelectivityVector::from_bitmap(bm.freeze())
        });
        let mut keep_actual = vec![false; n];
        keep_actual[7] = true;
        let mut scratch = JoinProbeScratch::default();
        table.mark_matching_rows(&flat, n, sel.as_ref(), &mut keep_actual, &mut scratch);

        let mut keep_ref = vec![false; n];
        keep_ref[7] = true;
        let probe = index.probe(
            &flat,
            n,
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        );
        if let Some(s) = &sel {
            for r in s.iter_selected() {
                if !keep_ref[r] && probe.contains(r) {
                    keep_ref[r] = true;
                }
            }
        } else {
            for (r, k) in keep_ref.iter_mut().enumerate() {
                if !*k && probe.contains(r) {
                    *k = true;
                }
            }
        }
        assert_eq!(keep_actual, keep_ref, "mismatch with use_sel={use_sel}");
    }
}
