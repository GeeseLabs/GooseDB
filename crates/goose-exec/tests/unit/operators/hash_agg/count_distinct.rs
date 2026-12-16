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

use goose_exec::test_utils::operators::hash_agg::count_distinct::*;

#[test]
fn grouped_pairs_merge_wide_and_packed_keys_without_losing_multiplicity() {
    let mut left = GroupedIntegers::default();
    let mut right = GroupedIntegers::default();
    left.groups.resize_with(4, GroupKeys::default);
    right.groups.resize_with(2, GroupKeys::default);
    for key in (0..12).chain([i64::MIN, i64::MAX, -1, 0]) {
        right.add(1, key);
        left.add(2, key);
    }
    left.merge(0, &right, 1);
    left.merge(2, &right, 1);
    left.merge(3, &right, 0);
    assert_eq!(
        left.groups.iter().map(GroupKeys::len).collect::<Vec<_>>(),
        [15, 0, 15, 0]
    );
    assert_eq!(
        left.bytes(),
        left.groups.capacity() * size_of::<GroupKeys>()
            + left.groups.iter().map(GroupKeys::heap_bytes).sum::<usize>()
    );
    for key in -75..75 {
        right.add(0, key);
    }
    left.merge(1, &right, 0);
    left.merge(1, &right, 0);
    assert_eq!(left.groups[1].len(), 150);
    assert_eq!(
        left.bytes(),
        left.groups.capacity() * size_of::<GroupKeys>()
            + left.groups.iter().map(GroupKeys::heap_bytes).sum::<usize>()
    );
}

#[test]
fn inline_numeric_sets_promote_on_new_keys_and_merge_exactly() {
    let mut dst = IntegerGroups::<i64>::new();
    dst.groups.resize_with(3, Default::default);
    let base = dst.bytes();
    for key in [i64::MIN, 0, -1, i64::MAX, i64::MIN, 0, 0] {
        dst.insert_key(0, key);
    }
    assert_eq!(dst.bytes(), base);
    assert!(matches!(dst.groups[0], IntegerSet::Inline { len: 4, .. }));
    let mut other = IntegerGroups::<i64>::new();
    other.groups.resize_with(2, Default::default);
    for key in [-1, i64::MAX, 5, 6, 7] {
        other.insert_key(0, key);
    }
    dst.merge_keys(0, &other, 0);
    assert!(matches!(dst.groups[0], IntegerSet::Inline { len: 7, .. }));
    assert_eq!(dst.bytes(), base);
    dst.insert_key(0, 8);
    assert!(matches!(&dst.groups[0], IntegerSet::Hashed(set) if set.len() == 8));
    let promoted = dst.bytes();
    assert!(promoted > base);
    dst.merge_keys(0, &other, 0);
    assert_eq!(dst.bytes(), promoted);
    for key in 0..64 {
        other.insert_key(1, key);
    }
    dst.merge_keys(1, &other, 1);
    assert_eq!(dst.groups[1].len(), 64);
    assert_eq!(dst.groups[2].len(), 0);
    dst.merge_keys(0, &other, 1);
    assert_eq!(dst.groups[0].len(), 67);
}

#[test]
fn string_set_accounting_matches_live_storage_after_growth_and_merge() {
    let mut dst = StringGroups::default();
    dst.groups.resize_with(2, StringSet::default);
    let payload = |i| format!("repeated string with a common prefix {i}");
    for i in 0..100 {
        dst.add(i % 2, payload(i).as_bytes());
    }
    let before = dst.bytes();
    dst.add(1, payload(11).as_bytes());
    assert_eq!(dst.bytes(), before);
    let mut src = StringGroups::default();
    src.groups.push(StringSet::default());
    src.add(0, payload(11).as_bytes());
    src.add(0, b"");
    src.add(0, b"new distinct text beyond the inline limit");
    dst.merge(1, &src, 0);
    dst.merge(1, &src, 0);
    assert_eq!(dst.groups[1].len, 52);
    assert_eq!(
        dst.slots_bytes,
        dst.groups
            .iter()
            .map(|s| s.slots.capacity() * size_of::<StringSlot>())
            .sum::<usize>()
    );
    // A large value occupies one sealed page; the empty key and its neighbor
    // remain distinguishable after merging across pages.
    let large = vec![b'x'; 90_000];
    src.add(0, &large);
    src.add(0, b"next page");
    dst.merge(1, &src, 0);
    let bytes = dst.bytes();
    dst.merge(1, &src, 0);
    assert_eq!(dst.bytes(), bytes);
    assert_eq!(dst.groups[1].len, 54);
    assert!(!dst.arena.buffers.is_empty());
    let mut collision = StringGroups::default();
    collision.groups.push(StringSet::default());
    for value in [b"one", b"two", b"one"] {
        collision.insert(0, value, 7);
    }
    assert_eq!(collision.groups[0].len, 2);
}
