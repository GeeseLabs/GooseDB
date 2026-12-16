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

use goose_vector::buffer::slab_ref_count;
use goose_vector::*;

fn allocations<T: Copy + Default + Send + Sync + 'static>(buf: &AlignedBuffer<T>) -> usize {
    let mut count = 0;
    buf.visit_allocation(&mut |_, _| count += 1);
    count
}

#[test]
fn shared_slab_mounts_typed_values_and_releases_empty_views() {
    let words: Vec<u8> = (0u64..24).flat_map(u64::to_le_bytes).collect();
    let slab = AlignedSlab::from_slice(&words);
    // SAFETY: Every bit pattern is a valid `u64`.
    let values = unsafe { AlignedBuffer::<u64>::from_shared_slab(&slab, 64, 16) };
    assert_eq!(values.as_slice(), (8u64..24).collect::<Vec<_>>());
    assert_eq!(values.as_ptr() as usize % CACHE_LINE_ALIGN, 0);
    assert_eq!(slab_ref_count(&slab), 2);

    let empty = values.slice(16, 0);
    let middle = values.slice(3, 2);
    assert_eq!(middle.as_slice(), [11, 12]);
    assert!(empty.is_empty());
    assert_eq!(allocations(&empty), 0);
    drop(values);
    drop(middle);
    assert_eq!(slab_ref_count(&slab), 1);

    let owned = AlignedBuffer::from_slice(&[1u32, 2, 3]);
    let empty = owned.slice(1, 0);
    assert_eq!(allocations(&empty), 0);
    assert_eq!(allocations(&owned), 1);

    let none = AlignedBuffer::<u8>::from_shared_slab_bytes(&slab, 192, 0);
    assert!(none.is_empty());
    assert_eq!(slab_ref_count(&slab), 1);
}

#[test]
fn shared_slab_zero_sized_values_do_not_retain_the_slab() {
    let slab = AlignedSlab::from_slice(&[7; 8]);
    // SAFETY: `()` has a single valid value and occupies no bytes.
    let units = unsafe { AlignedBuffer::<()>::from_shared_slab(&slab, 3, 1000) };
    assert_eq!(units.len(), 1000);
    assert_eq!(units.as_slice().len(), 1000);
    assert_eq!(allocations(&units), 0);
    assert_eq!(slab_ref_count(&slab), 1);
    assert_eq!(units.slice(10, 5).len(), 5);
}

#[test]
fn shared_slab_rejects_over_aligned_and_misplaced_values() {
    #[derive(Clone, Copy)]
    #[repr(C, align(128))]
    struct Wide([u8; 128]);
    impl Default for Wide {
        fn default() -> Self {
            Self([0; 128])
        }
    }
    let slab = AlignedSlab::from_slice(&[0; 512]);
    for len in [0, 1] {
        let wide = std::panic::catch_unwind(|| {
            // SAFETY: Every byte pattern is a valid `Wide`; the call must panic first.
            unsafe { AlignedBuffer::<Wide>::from_shared_slab(&slab, 128, len) }
        });
        assert!(wide.is_err());
    }
    for (offset, len) in [(8, 1), (64, 64), (usize::MAX - 63, 1)] {
        let mount = std::panic::catch_unwind(|| {
            // SAFETY: Every bit pattern is a valid `u64`; the call must panic first.
            unsafe { AlignedBuffer::<u64>::from_shared_slab(&slab, offset, len) }
        });
        assert!(mount.is_err(), "offset={offset} len={len}");
    }
    assert_eq!(slab_ref_count(&slab), 1);
}

#[test]
fn little_endian_value_append_preserves_bits_on_unaligned_input() {
    let bits = [0x8000_0000u32, 0x7fc0_1234, 0x7f80_0000];
    let mut source = vec![0];
    source.extend(bits.iter().flat_map(|v| v.to_le_bytes()));
    let mut floats = MutableBuffer::<f32>::new();
    floats.push(1.0);
    floats.extend_from_le_bytes(&source[1..]);
    assert_eq!(floats[0], 1.0);
    assert_eq!(
        floats[1..].iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
        bits
    );
    let mut integers = MutableBuffer::<i64>::new();
    for v in [i64::MIN, -1, 0, i64::MAX] {
        integers.extend_from_le_bytes(&v.to_le_bytes());
    }
    assert_eq!(integers.as_slice(), &[i64::MIN, -1, 0, i64::MAX]);
}

#[test]
fn gather_preserves_order_duplicates_alignment_and_lifetime() {
    let source = AlignedBuffer::from_slice(&[10i64, 20, 30]);
    let sliced = source.slice(1, 2);
    let gathered = AlignedBuffer::from_take(&sliced, &[1, 0, 1]);
    drop(sliced);
    drop(source);
    assert_eq!(gathered.as_slice(), &[30, 20, 30]);
    assert_eq!(gathered.as_ptr() as usize % CACHE_LINE_ALIGN, 0);
    assert!(AlignedBuffer::<i64>::from_take(&[], &[]).is_empty());
}

#[test]
fn gather_checks_bounds_for_ordinary_and_zero_sized_values() {
    assert!(std::panic::catch_unwind(|| AlignedBuffer::from_take(&[10u32], &[0, 1])).is_err());
    assert!(std::panic::catch_unwind(|| AlignedBuffer::from_take(&[()], &[0, 1])).is_err());
    assert_eq!(AlignedBuffer::from_take(&[(), ()], &[1, 0, 1]).len(), 3);
}

#[test]
fn aligned_initialization_stops_on_the_first_missing_value() {
    let mut seen = Vec::new();
    let out = AlignedBuffer::try_from_fn(5, |i| {
        seen.push(i);
        (i != 2).then_some(i)
    });
    assert!(out.is_none());
    assert_eq!(seen, [0, 1, 2]);
    assert!(
        AlignedBuffer::<u64>::try_from_fn(0, |_| unreachable!())
            .unwrap()
            .is_empty()
    );
}

#[test]
fn mutable_initialization_uses_valid_generic_values() {
    let mut buffer = MutableBuffer::<&str>::zeroed(2);
    assert_eq!(buffer.as_slice(), &["", ""]);
    buffer.resize(5, "new");
    assert_eq!(buffer.freeze().as_slice(), &["", "", "new", "new", "new"]);
}

#[test]
fn spare_capacity_mut_populates_uninitialized_slots_and_preserves_alignment() {
    let mut empty = MutableBuffer::<u64>::with_capacity(0);
    assert!(empty.spare_capacity_mut().is_empty());

    let mut buf = MutableBuffer::<u64>::with_capacity(6);
    buf.push(10);
    buf.push(20);
    let spare = buf.spare_capacity_mut();
    assert_eq!(spare.len(), 4);
    spare[..3].write_copy_of_slice(&[30, 40, 50]);
    // SAFETY: slots 0..2 were pushed and 2..5 were initialized above.
    unsafe {
        buf.set_len(5);
    }
    let frozen = buf.freeze();
    assert_eq!(frozen.as_slice(), &[10, 20, 30, 40, 50]);
    assert_eq!(frozen.as_ptr() as usize % CACHE_LINE_ALIGN, 0);

    let mut zst = MutableBuffer::<()>::with_capacity(4);
    assert_eq!(zst.spare_capacity_mut().len(), 4);
    zst.spare_capacity_mut()
        .fill(std::mem::MaybeUninit::new(()));
    // SAFETY: all 4 ZST elements were initialized above.
    unsafe {
        zst.set_len(4);
    }
    assert_eq!(zst.freeze().len(), 4);
}

#[test]
fn from_take_small_dict_lut_matches_scalar_and_checks_bounds() {
    for dict_len in [1usize, 2, 3, 11, 16, 17, 50, 64, 65] {
        let dict: Vec<i128> = (0..dict_len).map(|i| (i as i128) * 100 - 500).collect();
        let indices: Vec<u32> = (0..129).map(|i| ((i * 7 + 3) % dict_len) as u32).collect();
        let out = AlignedBuffer::from_take(&dict, &indices);
        let expected: Vec<i128> = indices.iter().map(|&idx| dict[idx as usize]).collect();
        assert_eq!(out.as_slice(), expected.as_slice(), "dict_len={dict_len}");

        let mut oob = indices.clone();
        oob[64] = dict_len as u32;
        assert!(
            std::panic::catch_unwind(|| AlignedBuffer::from_take(&dict, &oob)).is_err(),
            "expected OOB panic for dict_len={dict_len}"
        );
    }
}

#[test]
fn extend_exact_handles_empty_prereserved_and_growing_buffers() {
    let mut empty = MutableBuffer::<i64>::with_capacity(0);
    empty.extend_exact(std::iter::empty());
    assert!(empty.is_empty());

    let mut exact = MutableBuffer::<i64>::with_capacity(4);
    exact.extend_exact([10, 20, 30, 40].into_iter());
    assert_eq!(exact.as_slice(), &[10, 20, 30, 40]);

    let mut growing = MutableBuffer::<i64>::with_capacity(2);
    growing.push(1);
    growing.extend_exact((2_i32..11).map(|v| i64::from(v) * 3));
    assert_eq!(
        growing.freeze().as_slice(),
        &[1, 6, 9, 12, 15, 18, 21, 24, 27, 30]
    );
}
