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

use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::bitmap::SelectedIter;
use crate::bitmap::SelectivityVector;
use crate::error::VectorError;
use crate::vector::FlatVector;
use crate::vector::Vector;

/// A columnar batch of rows paired with an optional lazy `SelectivityVector`.
#[derive(Clone, Debug)]
pub struct RowVector {
    pub schema: Arc<Schema>,
    pub columns: Vec<Arc<Vector>>,
    pub num_rows: usize,
    pub selection: Option<SelectivityVector>,
}

impl PartialEq for RowVector {
    fn eq(&self, other: &Self) -> bool {
        if self.schema != other.schema || self.active_rows() != other.active_rows() {
            return false;
        }
        let a = self.compact();
        let b = other.compact();
        a.columns
            .iter()
            .zip(b.columns.iter())
            .all(|(ca, cb)| ca.as_ref() == cb.as_ref())
    }
}

impl Eq for RowVector {}

impl RowVector {
    pub fn new(schema: Arc<Schema>, columns: Vec<Arc<Vector>>) -> exn::Result<Self, VectorError> {
        if schema.len() != columns.len() {
            exn::bail!(VectorError::type_mismatch(format!(
                "Schema column count ({}) != vector count ({})",
                schema.len(),
                columns.len()
            )));
        }
        let num_rows = columns.first().map(|c| c.len()).unwrap_or(0);
        for (i, col) in columns.iter().enumerate() {
            if col.len() != num_rows {
                exn::bail!(VectorError::internal(format!(
                    "Column {i} has {} rows, expected {num_rows}",
                    col.len()
                )));
            }
        }
        Ok(Self {
            schema,
            columns,
            num_rows,
            selection: None,
        })
    }

    pub fn new_with_rows(
        schema: Arc<Schema>,
        columns: Vec<Arc<Vector>>,
        num_rows: usize,
    ) -> exn::Result<Self, VectorError> {
        if schema.len() != columns.len() {
            exn::bail!(VectorError::type_mismatch(format!(
                "Schema column count ({}) != vector count ({})",
                schema.len(),
                columns.len()
            )));
        }
        for (i, col) in columns.iter().enumerate() {
            if col.len() != num_rows {
                exn::bail!(VectorError::internal(format!(
                    "Column {i} has {} rows, expected {num_rows}",
                    col.len()
                )));
            }
        }
        Ok(Self {
            schema,
            columns,
            num_rows,
            selection: None,
        })
    }

    pub fn empty(schema: Arc<Schema>) -> Self {
        let cols = schema
            .fields
            .iter()
            .map(|f| Arc::new(Vector::new_null(f.data_type.clone(), 0)))
            .collect();
        Self {
            schema,
            columns: cols,
            num_rows: 0,
            selection: None,
        }
    }

    pub fn with_selection(mut self, selection: SelectivityVector) -> Self {
        assert_eq!(selection.len(), self.num_rows);
        if selection.is_all_selected() {
            self.selection = None;
        } else {
            self.selection = Some(selection);
        }
        self
    }

    /// Indices into the original column buffers, in selected row order.
    pub fn active_indices(&self) -> SelectedIter<'_> {
        self.selection.as_ref().map_or_else(
            || SelectedIter::Range(0..self.num_rows),
            SelectivityVector::iter_selected,
        )
    }

    pub fn active_rows(&self) -> usize {
        match &self.selection {
            None => self.num_rows,
            Some(sel) => sel.active_count(),
        }
    }

    pub fn column(&self, idx: usize) -> &Arc<Vector> {
        &self.columns[idx]
    }

    pub fn slice(&self, offset: usize, len: usize) -> Self {
        assert!(offset.saturating_add(len) <= self.num_rows);
        let columns = self
            .columns
            .iter()
            .map(|c| Arc::new(c.slice(offset, len)))
            .collect();
        let selection = self.selection.as_ref().map(|s| s.slice(offset, len));
        Self {
            schema: Arc::clone(&self.schema),
            columns,
            num_rows: len,
            selection: selection.filter(|s| !s.is_all_selected()),
        }
    }

    /// Materializes only active selected rows into a dense `RowVector` with `selection = None`.
    ///
    /// Convention: streaming operators share buffers zero-copy (`slice`/`take_shared`); any
    /// operator retaining batches across batch boundaries calls `compact()` / `into_compact()`,
    /// which shrinks sparse sliced buffers/bitmaps, variable-width slabs, and sparse dictionaries
    /// (`> 64 KiB` and `< 25%` utilized) so small retained slices release oversized backing slabs
    /// while already-compact columns keep zero-copy `Arc` sharing.
    pub fn compact(&self) -> Self {
        if let Some(sel) = self.selection.as_ref().filter(|sel| !sel.is_all_selected()) {
            if sel.is_empty_selection() {
                return Self::empty(Arc::clone(&self.schema));
            }
            return self.take(&sel.to_indices());
        }
        self.clone().into_compact()
    }

    /// Reuse an owned dense batch's column descriptors while compacting its payload.
    pub fn into_compact(mut self) -> Self {
        if let Some(sel) = self.selection.take().filter(|sel| !sel.is_all_selected()) {
            if sel.is_empty_selection() {
                return Self::empty(self.schema);
            }
            return self.take(&sel.to_indices());
        }
        for column in &mut self.columns {
            if let Some(packed) = column.repack_sparse_slabs_opt() {
                *column = Arc::new(packed);
            }
        }
        self
    }

    pub fn take(&self, indices: &[u32]) -> Self {
        self.gather(indices, Vector::take)
    }

    /// Gathers row descriptors while sharing variable-width payload storage. Suitable
    /// for short-lived kernel input; retaining consumers account for shared owners.
    pub fn take_shared(&self, indices: &[u32]) -> Self {
        self.gather(indices, Vector::take_shared)
    }

    /// Project and gather a recovery batch with one shared broadcast index buffer.
    pub fn gather_selected(
        &self,
        columns: &[usize],
        rows: &[u32],
    ) -> exn::Result<Self, VectorError> {
        let schema = self.schema.project(columns).map_err(VectorError::from)?;
        let mut zeros = None;
        let mut values = Vec::with_capacity(columns.len());
        for &i in columns {
            values.push(Arc::new(
                self.column(i).gather_with_indices(rows, &mut zeros)?,
            ));
        }
        Self::new_with_rows(Arc::new(schema), values, rows.len())
    }

    fn gather(&self, indices: &[u32], take: fn(&Vector, &[u32]) -> Vector) -> Self {
        let columns = self
            .columns
            .iter()
            .map(|col| Arc::new(take(col, indices)))
            .collect();
        Self {
            schema: Arc::clone(&self.schema),
            columns,
            num_rows: indices.len(),
            selection: None,
        }
    }

    pub fn get_row(&self, row: usize) -> Vec<ScalarValue> {
        self.columns.iter().map(|c| c.get_scalar(row)).collect()
    }

    pub fn concat(schema: Arc<Schema>, batches: &[RowVector]) -> exn::Result<Self, VectorError> {
        let materialized: Vec<RowVector> = batches
            .iter()
            .filter_map(|b| {
                let b = if let Some(sel) = b.selection.as_ref().filter(|s| !s.is_all_selected()) {
                    b.take_shared(&sel.to_indices())
                } else if b.selection.is_some() {
                    let mut dense = b.clone();
                    dense.selection = None;
                    dense
                } else {
                    b.clone()
                };
                (b.num_rows > 0).then_some(b)
            })
            .collect();
        if materialized.is_empty() {
            return Ok(Self::empty(schema));
        }
        if let Some(batch) = materialized
            .iter()
            .find(|batch| batch.columns.len() != schema.len())
        {
            exn::bail!(VectorError::type_mismatch(format!(
                "Cannot concatenate a batch with {} columns into a schema with {} columns",
                batch.columns.len(),
                schema.len(),
            )));
        }
        if materialized.len() == 1 {
            return Ok(materialized.into_iter().next().unwrap().into_compact());
        }
        let mut columns = Vec::with_capacity(schema.len());
        let total_rows: usize = materialized.iter().map(|b| b.num_rows).sum();
        for (col_idx, field) in schema.fields.iter().enumerate() {
            let col_vecs: Vec<&Vector> = materialized
                .iter()
                .map(|b| b.columns[col_idx].as_ref())
                .collect();
            let merged = Vector::concat(&field.data_type, &col_vecs)?;
            columns.push(Arc::new(merged.repack_sparse_slabs()));
        }
        Self::new_with_rows(schema, columns, total_rows)
    }

    /// Visits retained allocations by identity so a collection of sliced or shared
    /// batches can charge each allocation exactly once while any reference is live.
    pub fn visit_allocations(&self, mut visit: impl FnMut(usize, usize)) {
        if let Some(sel) = &self.selection {
            sel.visit_allocations(&mut visit);
        }
        for col in &self.columns {
            col.visit_allocations(&mut visit);
        }
    }

    /// Lower bound on heap bytes released by removing this row batch from a buffer.
    /// Only uniquely owned column handles and backing allocations count. Multiple
    /// slices of one slab can conservatively understate what the buffer will free.
    pub fn exclusive_bytes(&self) -> usize {
        let mut bytes = size_of::<Self>() + self.columns.capacity() * size_of::<Arc<Vector>>();
        for column in &self.columns {
            if Arc::strong_count(column) == 1 {
                column.visit_backing::<true>(&mut |_, size| bytes = bytes.saturating_add(size));
            }
        }
        bytes
    }

    /// Size of the emitted values in decoded form, excluding inaccessible rows and slab capacity.
    pub fn decoded_bytes(&self) -> usize {
        self.decoded_bytes_in_range(0..self.num_rows)
    }

    /// Computes the same charge for a slice without cloning any vectors or scalar constants.
    pub fn decoded_bytes_in_range(&self, range: std::ops::Range<usize>) -> usize {
        assert!(range.start <= range.end && range.end <= self.num_rows);
        let rows = match &self.selection {
            Some(_) if range.len() == self.num_rows => self.active_rows(),
            Some(sel) => sel.iter_selected().filter(|i| range.contains(i)).count(),
            None => range.len(),
        };
        self.columns
            .iter()
            .map(|col| col.decoded_bytes_for(range.clone(), self.selection.as_ref(), rows))
            .sum()
    }

    pub fn approx_memory_bytes(&self) -> usize {
        let mut seen = goose_ir::hash::TableSet::default();
        let mut total = std::mem::size_of::<Self>()
            + self.columns.capacity() * std::mem::size_of::<Arc<Vector>>();
        self.visit_allocations(|id, bytes| {
            if seen.insert(id) {
                total += bytes;
            }
        });
        total
    }

    /// Computes the logical byte footprint of this batch's live rows without charging unreferenced
    /// capacity from shared parent slabs.
    pub fn logical_byte_size(&self) -> usize {
        fn vector_logical_bytes(v: &Vector) -> usize {
            match v {
                Vector::Constant(c) => {
                    16 + match c.value() {
                        ScalarValue::Utf8(s) => s.len(),
                        ScalarValue::Binary(b) => b.len(),
                        ScalarValue::Variant(v) => v.as_bytes().len(),
                        _ => 16,
                    }
                }
                Vector::Dictionary(d) => {
                    if d.values.len() <= d.indices.len() {
                        d.indices.len() * 4
                            + d.nulls.as_ref().map_or(0, |b| b.len().div_ceil(8))
                            + vector_logical_bytes(&d.values.to_vector())
                    } else {
                        v.decoded_bytes()
                    }
                }
                Vector::Flat(f) => {
                    let nulls = f.nulls().map_or(0, |b| b.len().div_ceil(8));
                    let data = match f {
                        FlatVector::Boolean { len, .. } => len.div_ceil(8),
                        FlatVector::Int8 { .. } | FlatVector::UInt8 { .. } => f.len(),
                        FlatVector::Int16 { .. } | FlatVector::UInt16 { .. } => f.len() * 2,
                        FlatVector::UInt32 { .. } => f.len() * 4,
                        FlatVector::UInt64 { .. } => f.len() * 8,
                        FlatVector::Int32 { .. }
                        | FlatVector::Float32 { .. }
                        | FlatVector::Date32 { .. } => f.len() * 4,
                        FlatVector::Int64 { .. }
                        | FlatVector::Float64 { .. }
                        | FlatVector::TimestampMicros { .. } => f.len() * 8,
                        FlatVector::Decimal128 { .. } => f.len() * 16,
                        FlatVector::Utf8 { views, nulls, .. } => {
                            let ool: usize = views
                                .as_slice()
                                .iter()
                                .enumerate()
                                .map(|(i, view)| {
                                    if nulls.as_ref().is_none_or(|n| n.is_set(i))
                                        && !view.is_inline()
                                    {
                                        view.len as usize
                                    } else {
                                        0
                                    }
                                })
                                .sum();
                            views.len() * 16 + ool
                        }
                        FlatVector::Binary { views, nulls, .. } => {
                            let ool: usize = views
                                .as_slice()
                                .iter()
                                .enumerate()
                                .map(|(i, view)| {
                                    if nulls.as_ref().is_none_or(|n| n.is_set(i))
                                        && !view.0.is_inline()
                                    {
                                        view.0.len as usize
                                    } else {
                                        0
                                    }
                                })
                                .sum();
                            views.len() * 16 + ool
                        }
                        FlatVector::Variant { slices, nulls, .. } => {
                            let arena_live: usize = slices
                                .as_slice()
                                .iter()
                                .enumerate()
                                .map(|(i, s)| {
                                    if nulls.as_ref().is_none_or(|n| n.is_set(i)) {
                                        s.len as usize
                                    } else {
                                        0
                                    }
                                })
                                .sum();
                            slices.len() * 8 + arena_live
                        }
                    };
                    nulls + data
                }
            }
        }
        let sel_bytes = self
            .selection
            .as_ref()
            .and_then(|s| s.bitmap())
            .map_or(0, |b| b.len().div_ceil(8));
        sel_bytes
            + self
                .columns
                .iter()
                .map(|c| vector_logical_bytes(c))
                .sum::<usize>()
    }
}

#[cfg(test)]
mod decoded_size_tests {
    use goose_ir::DataType;
    use goose_ir::Field;

    use super::*;
    use crate::bitmap::Bitmap;

    #[test]
    fn concat_rejects_a_mismatched_column_count_before_indexing() {
        let narrow = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let wide = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let column =
            Arc::new(Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap());
        let narrow = RowVector::new(narrow, vec![column.clone()]).unwrap();
        let matching = RowVector::new(wide.clone(), vec![column.clone(), column]).unwrap();
        for batches in [vec![narrow.clone()], vec![matching, narrow]] {
            let failure = RowVector::concat(wide.clone(), &batches).unwrap_err();
            assert_eq!(failure.code, goose_ir::ErrorCode::TypeMismatch);
        }
    }

    #[test]
    fn selected_payload_excludes_inactive_rows_and_shared_slab_capacity() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
        let column = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("a".repeat(5000)),
                ScalarValue::Utf8("b".repeat(100)),
                ScalarValue::Utf8("c".into()),
            ],
        )
        .unwrap();
        let batch = RowVector::new(schema, vec![Arc::new(column)]).unwrap();
        assert_eq!(batch.slice(1, 2).decoded_bytes(), 132);
        let selected = batch.with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            false, true, true,
        ])));
        assert_eq!(selected.decoded_bytes(), 132);
    }

    #[test]
    fn hoisted_payload_bytes_matches_per_row_reference_across_nulls_dicts_and_selections() {
        let len = 140usize;
        let scalars: Vec<ScalarValue> = (0..len)
            .map(|i| {
                if i % 11 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else if i % 3 == 0 {
                    ScalarValue::Utf8("short".into())
                } else {
                    ScalarValue::Utf8(format!("long-payload-string-{i:04}"))
                }
            })
            .collect();
        let flat_nullable = Vector::from_scalars(&DataType::Utf8, &scalars).unwrap();
        let ref_sum = |v: &Vector, r: std::ops::Range<usize>, sel: Option<&SelectivityVector>| {
            r.filter(|&i| sel.is_none_or(|s| s.is_selected(i)))
                .map(|i| v.out_of_line_bytes(i))
                .sum::<usize>()
        };
        for range in [0..len, 13..131, 64..128] {
            let expected = ref_sum(&flat_nullable, range.clone(), None);
            assert_eq!(
                flat_nullable.payload_bytes_for(range.clone(), None, range.len()),
                expected
            );
        }

        let dict_vals = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("inline".into()),
                    ScalarValue::Utf8("out-of-line-entry-alpha".into()),
                    ScalarValue::Utf8("out-of-line-entry-beta-123".into()),
                ],
            )
            .unwrap()
            .to_flat(),
        );
        let indices: Vec<u32> = (0..len).map(|i| (i % 3) as u32).collect();
        let dict_vec = Vector::Dictionary(crate::vector::DictionaryVector {
            values: dict_vals,
            indices: crate::buffer::AlignedBuffer::from_slice(&indices),
            nulls: None,
        });
        let sel = SelectivityVector::from_bitmap(Bitmap::from_bools(
            &(0..len).map(|i| i % 4 != 1).collect::<Vec<_>>(),
        ));
        assert_eq!(
            dict_vec.payload_bytes_for(0..len, None, len),
            ref_sum(&dict_vec, 0..len, None)
        );
        assert_eq!(
            dict_vec.payload_bytes_for(0..len, Some(&sel), sel.active_count()),
            ref_sum(&dict_vec, 0..len, Some(&sel))
        );
    }

    #[test]
    fn logical_byte_size_scales_with_rows_for_sparse_shared_dictionary() {
        let dict_vals = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..4096)
                    .map(|i| ScalarValue::Utf8(format!("long_shared_dictionary_payload_{i:06}")))
                    .collect::<Vec<_>>(),
            )
            .unwrap()
            .to_flat(),
        );
        let sparse_dict = Arc::new(Vector::Dictionary(crate::vector::DictionaryVector {
            values: dict_vals,
            indices: crate::buffer::AlignedBuffer::from_slice(&[3u32, 17, 4095, 0]),
            nulls: None,
        }));
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let batch = RowVector::new(schema, vec![Arc::clone(&sparse_dict)]).unwrap();
        assert_eq!(batch.logical_byte_size(), sparse_dict.decoded_bytes());
        assert!(batch.logical_byte_size() < 1024);
    }

    #[test]
    fn compact_releases_oversized_fixed_width_and_bitmap_slices() {
        let n = 600_000usize;
        let ints = crate::buffer::AlignedBuffer::from((0..n as i64).collect::<Vec<_>>());
        let bools = Bitmap::from_bools(&(0..n).map(|i| i % 3 == 0).collect::<Vec<_>>());
        let nulls = Bitmap::from_bools(&(0..n).map(|i| i % 5 != 0).collect::<Vec<_>>());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("flag", DataType::Boolean, true),
        ]));
        let full = RowVector::new(
            schema,
            vec![
                Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: ints,
                    nulls: Some(nulls.clone()),
                })),
                Arc::new(Vector::Flat(FlatVector::Boolean {
                    values: bools,
                    nulls: Some(nulls),
                    len: n,
                })),
            ],
        )
        .unwrap();

        let retained = full.slice(100, 10).compact();
        let mut retained_bytes = 0usize;
        retained.visit_allocations(&mut |_, size| retained_bytes += size);
        assert!(
            retained_bytes < 1024,
            "expected compact slice to release >64 KiB backing buffers, got {retained_bytes}"
        );
        assert!(!retained.column(0).shares_storage(full.column(0)));
        assert!(!retained.column(1).shares_storage(full.column(1)));
        for i in 0..10 {
            let row = 100 + i;
            assert_eq!(retained.get_row(i), full.get_row(row));
        }

        // Dense slices (>= 25% utilization) keep zero-copy Arc sharing.
        let dense = full.slice(0, n / 2).compact();
        assert!(dense.column(0).shares_storage(full.column(0)));
        assert!(dense.column(1).shares_storage(full.column(1)));
    }

    #[test]
    fn compact_materializes_sparse_shared_dictionary_and_releases_dict_slab() {
        let dict_len = 4096usize;
        let dict_vals = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..dict_len)
                    .map(|i| ScalarValue::Utf8(format!("long_shared_dictionary_payload_{i:06}")))
                    .collect::<Vec<_>>(),
            )
            .unwrap()
            .to_flat(),
        );
        let indices: Vec<u32> = (0..dict_len as u32).collect();
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let full = RowVector::new(
            schema,
            vec![Arc::new(Vector::Dictionary(
                crate::vector::DictionaryVector {
                    values: Arc::clone(&dict_vals),
                    indices: crate::buffer::AlignedBuffer::from_slice(&indices),
                    nulls: None,
                },
            ))],
        )
        .unwrap();
        assert_eq!(Arc::strong_count(&dict_vals), 2);

        // Both a small slice and a strongly-filtered selection materialize & release `dict_vals`.
        let sliced = full.slice(20, 8).compact();
        let mut active = vec![false; dict_len];
        for r in [5usize, 101, 2000, 4095] {
            active[r] = true;
        }
        let filtered = full
            .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&active)))
            .compact();

        assert_eq!(Arc::strong_count(&dict_vals), 1);
        assert!(matches!(sliced.column(0).as_ref(), Vector::Flat(_)));
        assert!(matches!(filtered.column(0).as_ref(), Vector::Flat(_)));
        let mut filtered_bytes = 0usize;
        filtered.visit_allocations(&mut |_, size| filtered_bytes += size);
        assert!(
            filtered_bytes < 4096,
            "expected materialized sparse dictionary to release large slab, got {filtered_bytes}"
        );
        for (i, r) in [5usize, 101, 2000, 4095].into_iter().enumerate() {
            assert_eq!(
                filtered.column(0).get_scalar(i),
                ScalarValue::Utf8(format!("long_shared_dictionary_payload_{r:06}"))
            );
        }
        for i in 0..8 {
            assert_eq!(
                sliced.column(0).get_scalar(i),
                ScalarValue::Utf8(format!("long_shared_dictionary_payload_{:06}", 20 + i))
            );
        }
    }
}
