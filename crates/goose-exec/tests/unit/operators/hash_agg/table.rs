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

mod large_slab_tests {
    use std::sync::Arc;

    use goose_exec::test_utils::operators::hash_agg::table::*;
    use goose_vector::StringBuffer;
    use goose_vector::StringView;

    #[test]
    fn substantial_first_batch_reuses_a_large_slab_after_observed_inserts() {
        let size = MAX_ADOPTED_INPUT_SLAB_BYTES * 2;
        let bytes = Arc::new(vec![b'a'; size]);
        let input = Arc::new(vec![StringBuffer::Owned(bytes.clone())]);
        let mut arena = StringArena::default();
        assert!(arena.prepare_shared_input(&input, usize::MAX).is_none());
        let first = StringView::new_out_of_line(&bytes[..size / 4], 0, 0);
        let copied = store_str_view_with_base(first, &input, None, &mut arena);
        let next = StringView::new_out_of_line(&bytes[size / 4..], 0, (size / 4) as u32);
        let reused = store_str_view_with_base(next, &input, None, &mut arena);
        assert_ne!(stored_view_bytes(&copied, &arena).as_ptr(), bytes.as_ptr());
        assert_eq!(
            stored_view_bytes(&reused, &arena).as_ptr(),
            bytes[size / 4..].as_ptr()
        );

        let mut copied = StringArena::default();
        let text = vec![b'b'; 600 * 1024];
        let a = store_str_bytes(&text, &mut copied);
        let b = store_str_bytes(&text, &mut copied);
        assert_ne!(a.out_of_line_loc().0, b.out_of_line_loc().0);
        assert_eq!(
            stored_view_bytes(&a, &copied),
            stored_view_bytes(&b, &copied)
        );
    }

    #[test]
    fn large_recurring_slab_adoption_requires_live_keys_and_headroom() {
        let size = MAX_ADOPTED_INPUT_SLAB_BYTES + 4096;
        let bytes = Arc::new(vec![b'x'; size]);
        let input = Arc::new(vec![StringBuffer::Owned(bytes.clone())]);
        let mut arena = StringArena::default();
        assert!(arena.prepare_shared_input(&input, usize::MAX).is_none());
        assert!(arena.prepare_shared_input(&input, usize::MAX).is_none());
        let first = StringView::new_out_of_line(&bytes[..size / 2], 0, 0);
        let copied = store_str_view_with_base(first, &input, None, &mut arena);
        assert!(arena.prepare_shared_input(&input, size - 1).is_none());
        let base = arena.prepare_shared_input(&input, size).unwrap();
        let last = StringView::new_out_of_line(&bytes[size / 2..], 0, (size / 2) as u32);
        let retained = store_str_view_with_base(last, &input, Some(base), &mut arena);
        assert_eq!(stored_view_bytes(&copied, &arena), &bytes[..size / 2]);
        assert_eq!(
            stored_view_bytes(&retained, &arena).as_ptr(),
            bytes[size / 2..].as_ptr()
        );
        let unrelated = Arc::new(vec![StringBuffer::Owned(Arc::new(vec![0; size]))]);
        assert!(arena.prepare_shared_input(&unrelated, usize::MAX).is_none());
        assert!(arena.prepare_shared_input(&unrelated, usize::MAX).is_none());
    }
}

mod group_id_tests {
    use goose_exec::test_utils::operators::hash_agg::table::*;

    #[test]
    fn group_capacity_rejects_the_empty_slot_sentinel_before_insertion() {
        assert!(check_group_capacity(MAX_GROUPS - 1, 1).is_ok());
        let error = check_group_capacity(MAX_GROUPS - 1, 2).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::QuotaExceeded);
        assert!(check_group_capacity(MAX_GROUPS, 1).is_err());
        assert!(check_group_capacity(usize::MAX, usize::MAX).is_err());

        let mut groups = MAX_GROUPS - 1;
        assert_eq!(next_group_id(&mut groups), u32::MAX - 1);
        assert_eq!(groups, MAX_GROUPS);
        let mut full = MAX_GROUPS;
        let insert = std::panic::catch_unwind(move || next_group_id(&mut full));
        assert!(insert.is_err(), "group u32::MAX must never be assigned");
    }
}

mod slot_hash_tests {
    use std::sync::Arc;

    use goose_exec::test_utils::operators::hash_agg::table::*;
    use goose_ir::DataType;
    use goose_vector::StringView;

    /// Mean distance from each group's home slot to the slot holding it.
    fn mean_probe_length<K: GroupKeyStore>(
        table: &AggHashTable<K>,
        hash: impl Fn(usize) -> u64,
    ) -> f64 {
        let mask = table.slots.len() - 1;
        let ids = if K::TAG_SLOTS { mask as u32 } else { u32::MAX };
        let mut total = 0;
        for (slot, &entry) in table.slots.iter().enumerate() {
            if entry != u32::MAX {
                let home =
                    AggHashTable::<K>::slot_key(hash((entry & ids) as usize)) as usize & mask;
                total += slot.wrapping_sub(home) & mask;
            }
        }
        total as f64 / table.num_groups as f64
    }

    #[test]
    fn keys_sharing_exchange_bucket_bits_spread_across_home_slots() {
        // A 64-bucket exchange routes on the low six hash bits, so one worker
        // can receive only keys that agree on them.
        let keys: Vec<i64> = (0..)
            .filter(|&k: &i64| goose_ir::hash::hash_u64(k as u64) & 63 == 0)
            .take(10_000)
            .collect();
        let mut table = I64AggTable::with_config(&DataType::Int64, Arc::new(vec![]), 16);
        for (gid, &k) in keys.iter().enumerate() {
            let hash = goose_ir::hash::hash_u64(k as u64);
            assert_eq!(table.find_or_insert(k, hash), gid as u32);
        }
        for (gid, &k) in keys.iter().enumerate() {
            let hash = goose_ir::hash::hash_u64(k as u64);
            assert_eq!(table.find_or_insert(k, hash), gid as u32);
        }
        assert_eq!(table.num_groups, keys.len());
        let mask = table.slots.len() - 1;
        let homes: goose_ir::hash::TableSet<usize> = keys
            .iter()
            .map(|&k| slot_hash(goose_ir::hash::hash_u64(k as u64)) as usize & mask)
            .collect();
        // The raw low bits would leave at most one home slot in 64 reachable.
        assert!(
            homes.len() > keys.len() / 2,
            "{} distinct homes",
            homes.len()
        );
        let mean = mean_probe_length(&table, |gid| goose_ir::hash::hash_u64(keys[gid] as u64));
        assert!(mean < 2.0, "mean probe length {mean}");

        // String keys also derive their slot tags from the mixed hash.
        let mut strings = Utf8AggTable::new(Arc::new(vec![]), 16);
        let names: Vec<String> = (0..).map(|i| format!("key-{i}")).take(4096).collect();
        let hash = |gid: usize| goose_ir::hash::hash_u64(gid as u64) << 6;
        for _ in 0..2 {
            for (gid, name) in names.iter().enumerate() {
                let view = StringView::new_inline(name.as_bytes());
                let found = strings.find_or_insert_view(view, &[], hash(gid));
                assert_eq!(found, gid as u32);
            }
        }
        assert!(mean_probe_length(&strings, hash) < 2.0);
    }
}
