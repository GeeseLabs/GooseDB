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

//! Bounded, compressed cross-node runtime filter serialization primitives.
//!
//! Enforces the protocol runtime-filter hard byte ceiling while preserving coordinator-budgeted
//! high-cardinality Bloom filters (up to `KeyRange::MAX_WORDS` = 128 MiB):
//! - Caps each filter key's wire footprint at the caller's `max_bytes` (protocol ceiling
//!   [`MAX_RF_WIRE_BYTES`]).
//! - Oversized blocked Bloom filters are folded down to a smaller power-of-two width via exact
//!   OR-folding (`folded[i & (target - 1)] |= words[i]`), preserving zero false negatives because
//!   `BloomFilter::block_probe` indexes `hash & (len - 1)` with a length-independent probe mask.
//! - Oversized exact rings are converted to a bounded Bloom filter (or exact MinMax + 64-bit
//!   residue mask if the resulting Bloom exceeds 50% bit density).
//! - Payloads at or above [`RF_COMPRESS_MIN_BYTES`] are compressed via the installed
//!   `WireChunkCompression` codec (LZ4) whenever compression shrinks the wire image.
//! - Decode pre-charges `MemoryReservation` before allocating word buffers.

use std::borrow::Cow;
use std::sync::Arc;

use super::DistributedError;
use super::protocol::BufReader;
use super::protocol::BufWriter;
use super::protocol::KeyRange;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

/// Protocol per-key wire byte ceiling for cross-node runtime filters (`KeyRange::MAX_WORDS * 8`).
pub const MAX_RF_WIRE_BYTES: usize = KeyRange::MAX_WORDS * 8;

/// Minimum raw word payload size (bytes) eligible for LZ4 wire compression.
pub const RF_COMPRESS_MIN_BYTES: usize = 4 * 1024;

const FLAG_IS_BLOOM: u8 = 0x01;
const FLAG_COMPRESSED: u8 = 0x02;
const KNOWN_FLAGS_MASK: u8 = FLAG_IS_BLOOM | FLAG_COMPRESSED;

fn is_bloom_saturated(words: &[u64]) -> bool {
    let total_bits = words.len().saturating_mul(64);
    let set_bits: usize = words.iter().map(|w| w.count_ones() as usize).sum();
    set_bits.saturating_mul(2) > total_bits
}

fn wire_span(min: i64, max: i64, mask: u64, capacity: usize, is_bloom: bool) -> (usize, usize) {
    if capacity == 0 || mask == 0 {
        return (0, 0);
    }
    let span = max.div_euclid(64).abs_diff(min.div_euclid(64)) + 1;
    if is_bloom || span > capacity as u64 {
        (0, capacity)
    } else {
        (min.div_euclid(64) as usize & (capacity - 1), span as usize)
    }
}

/// Compacts `range` so its membership word buffer never exceeds `max_bytes` while preserving
/// exact zero-false-negative pruning semantics (`min`, `max`, and 64-bit `mask` always survive).
pub fn compact_key_range_for_wire(range: &KeyRange, max_bytes: usize) -> KeyRange {
    if range.mask == 0 {
        return KeyRange {
            min: range.min,
            max: range.max,
            mask: 0,
            is_bloom: false,
            words: Vec::new(),
        };
    }
    let raw_bytes = range.words.len().saturating_mul(8);
    if range.words.is_empty() || raw_bytes <= max_bytes {
        return range.clone();
    }

    let max_words = (max_bytes / 8).min(KeyRange::MAX_WORDS);
    if max_words == 0 {
        return KeyRange {
            min: range.min,
            max: range.max,
            mask: range.mask,
            is_bloom: false,
            words: Vec::new(),
        };
    }
    // `max_words >= 1`, so `prev_power_of_two` is `1 << max_words.ilog2()`.
    let target_words = 1usize << max_words.ilog2();
    let mut folded = vec![0u64; target_words];

    if range.is_bloom {
        if !range.words.len().is_power_of_two() {
            // Non-power-of-two Bloom cannot fold safely; fall back to exact MinMax + mask.
            return KeyRange {
                min: range.min,
                max: range.max,
                mask: range.mask,
                is_bloom: false,
                words: Vec::new(),
            };
        }
        let target_mask = target_words - 1;
        for (idx, &word) in range.words.iter().enumerate() {
            folded[idx & target_mask] |= word;
        }
    } else {
        let cap = range.words.len();
        let span = range.max.div_euclid(64).abs_diff(range.min.div_euclid(64)) + 1;
        if !cap.is_power_of_two() || span > cap as u64 {
            return KeyRange {
                min: range.min,
                max: range.max,
                mask: range.mask,
                is_bloom: false,
                words: Vec::new(),
            };
        }
        let cap_mask = cap - 1;
        for word_idx in range.min.div_euclid(64)..=range.max.div_euclid(64) {
            let mut bits = range.words[(word_idx as usize) & cap_mask];
            while bits != 0 {
                let bit = bits.trailing_zeros();
                let key = word_idx.saturating_mul(64).saturating_add(i64::from(bit));
                goose_vector::BloomFilter::insert_block_hash(
                    &mut folded,
                    goose_ir::hash::hash_u64(key as u64),
                );
                bits &= bits - 1;
            }
        }
    }

    if is_bloom_saturated(&folded) {
        return KeyRange {
            min: range.min,
            max: range.max,
            mask: range.mask,
            is_bloom: false,
            words: Vec::new(),
        };
    }

    KeyRange {
        min: range.min,
        max: range.max,
        mask: range.mask,
        is_bloom: true,
        words: folded,
    }
}

/// Encodes a [`KeyRange`] with hard byte cap (`max_bytes`) and optional LZ4 compression.
pub fn encode_bounded_key_range(range: &KeyRange, max_bytes: usize, w: &mut BufWriter) {
    if range.mask == 0 {
        w.i64(range.min);
        w.i64(range.max);
        w.u64(0);
        w.u8(0);
        w.u32(0);
        return;
    }
    // Borrow directly when already within `max_bytes` to avoid cloning multi-MiB Bloom buffers.
    let compacted: Cow<'_, KeyRange> =
        if range.words.is_empty() || range.words.len().saturating_mul(8) <= max_bytes {
            Cow::Borrowed(range)
        } else {
            Cow::Owned(compact_key_range_for_wire(range, max_bytes))
        };
    w.i64(compacted.min);
    w.i64(compacted.max);
    w.u64(compacted.mask);
    let capacity = compacted.words.len();
    let (start, count) = wire_span(
        compacted.min,
        compacted.max,
        compacted.mask,
        capacity,
        compacted.is_bloom,
    );
    if count == 0 {
        w.u8(if compacted.is_bloom { FLAG_IS_BLOOM } else { 0 });
        w.u32(0);
        return;
    }

    let mut raw = Vec::with_capacity(count * 8);
    let cap_mask = capacity - 1;
    for i in 0..count {
        raw.extend_from_slice(&compacted.words[(start + i) & cap_mask].to_le_bytes());
    }
    let compressed = (raw.len() >= RF_COMPRESS_MIN_BYTES)
        .then(goose_vector::wire_chunk_compression)
        .flatten()
        .and_then(|codec| codec.compress(&raw))
        .filter(|buf| buf.len() < raw.len());

    let mut flags = if compacted.is_bloom { FLAG_IS_BLOOM } else { 0 };
    if let Some(payload) = compressed {
        flags |= FLAG_COMPRESSED;
        w.u8(flags);
        w.u32(capacity as u32);
        w.bytes(&payload);
    } else {
        w.u8(flags);
        w.u32(capacity as u32);
        w.bytes(&raw);
    }
}

/// Decodes a bounded [`KeyRange`], pre-charging word memory to `pool` before allocating.
pub fn decode_bounded_key_range(
    r: &mut BufReader<'_>,
    max_bytes: usize,
    pool: Option<&Arc<MemoryPool>>,
) -> exn::Result<(KeyRange, MemoryReservation), DistributedError> {
    let min = r.i64()?;
    let max = r.i64()?;
    let mask = r.u64()?;
    let flags = r.u8()?;
    let capacity = r.u32()? as usize;

    if flags & !KNOWN_FLAGS_MASK != 0 {
        return Err(DistributedError::data_corruption("Unknown runtime filter wire flags").into());
    }
    let is_bloom = (flags & FLAG_IS_BLOOM) != 0;
    let is_compressed = (flags & FLAG_COMPRESSED) != 0;

    let max_words = (max_bytes / 8).min(KeyRange::MAX_WORDS);
    if (mask != 0 && min > max)
        || capacity > max_words
        || (capacity != 0 && !capacity.is_power_of_two())
    {
        return Err(
            DistributedError::data_corruption("Invalid bounded runtime filter range").into(),
        );
    }

    let mut reservation = MemoryReservation::new(pool.cloned(), "BoundedRuntimeFilterDecode");
    if mask == 0 || capacity == 0 {
        return Ok((
            KeyRange {
                min,
                max,
                mask,
                is_bloom,
                words: Vec::new(),
            },
            reservation,
        ));
    }

    let (start, count) = wire_span(min, max, mask, capacity, is_bloom);
    let expected_raw_len = count
        .checked_mul(8)
        .ok_or_else(|| DistributedError::data_corruption("Runtime filter byte length overflow"))?;
    let payload = r.bytes()?;

    let raw_bytes = if is_compressed {
        let codec = goose_vector::wire_chunk_compression().ok_or_else(|| {
            DistributedError::internal(
                "Received compressed runtime filter without WireChunkCompression installed",
            )
        })?;
        // Charge temporary decompression buffer + final word ring.
        let word_bytes = capacity.saturating_mul(8);
        reservation
            .try_grow(expected_raw_len.saturating_add(word_bytes))
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        let mut decoded = vec![0u8; expected_raw_len];
        codec
            .decompress_into(&payload, &mut decoded)
            .map_err(|e| DistributedError::from_vector_value(&e))?;
        decoded
    } else {
        if payload.len() != expected_raw_len {
            return Err(DistributedError::data_corruption(format!(
                "Runtime filter payload length {} does not match expected {expected_raw_len}",
                payload.len()
            ))
            .into());
        }
        reservation
            .try_grow(capacity.saturating_mul(8))
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        payload
    };

    let mut words = vec![0u64; capacity];
    let cap_mask = capacity - 1;
    for (i, chunk) in raw_bytes.as_chunks::<8>().0.iter().enumerate() {
        words[(start + i) & cap_mask] = u64::from_le_bytes(*chunk);
    }
    if is_compressed {
        reservation.shrink(expected_raw_len);
    }

    Ok((
        KeyRange {
            min,
            max,
            mask,
            is_bloom,
            words,
        },
        reservation,
    ))
}
