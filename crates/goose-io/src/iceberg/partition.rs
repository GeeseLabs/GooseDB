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

//! Iceberg partition values for data files and projected scan predicates.

use goose_ir::PartitionTransform;
use goose_ir::ScalarValue;
use goose_ir::civil_from_days;

use crate::IoError;

pub(crate) const MICROS_PER_DAY: i64 = 86_400_000_000;
pub(crate) const MICROS_PER_HOUR: i64 = 3_600_000_000;

/// The spec has been validated against the source schema before processing rows.
pub(crate) fn transform_value(
    transform: PartitionTransform,
    value: ScalarValue,
) -> exn::Result<ScalarValue, IoError> {
    use PartitionTransform::*;
    if transform == Identity {
        return Ok(value);
    }
    if let ScalarValue::Null(dt) = value {
        return Ok(ScalarValue::Null(
            transform.result_type(&dt).map_err(IoError::from)?,
        ));
    }
    let invalid = || {
        IoError::invalid_sql(format!(
            "Invalid input for Iceberg partition transform {transform}"
        ))
    };
    let overflow =
        || IoError::overflow(format!("Iceberg partition transform {transform} overflow"));
    Ok(match transform {
        Identity => value,
        Year | Month | Day => {
            let days = match value {
                ScalarValue::Date32(d) => d,
                ScalarValue::TimestampMicros(us) => us.div_euclid(MICROS_PER_DAY) as i32,
                _ => return Err(invalid().into()),
            };
            if transform == Day {
                return Ok(ScalarValue::Date32(days));
            }
            let (year, month, _) = civil_from_days(days);
            let years = year - 1970;
            ScalarValue::Int32(if transform == Year {
                years
            } else {
                years * 12 + month as i32 - 1
            })
        }
        Hour => {
            let ScalarValue::TimestampMicros(us) = value else {
                return Err(invalid().into());
            };
            ScalarValue::Int32(
                i32::try_from(us.div_euclid(MICROS_PER_HOUR)).map_err(|_| overflow())?,
            )
        }
        Bucket(n) if n > 0 => {
            let hash = partition_hash(&value).ok_or_else(invalid)?;
            ScalarValue::Int32(((hash & 0x7fff_ffff) % n) as i32)
        }
        Truncate(width) if width > 0 => {
            let floor = |n: i128| {
                n.checked_sub(n.rem_euclid(i128::from(width)))
                    .ok_or_else(overflow)
            };
            match value {
                ScalarValue::Int32(n) => {
                    ScalarValue::Int32(i32::try_from(floor(n.into())?).map_err(|_| overflow())?)
                }
                ScalarValue::Int64(n) => {
                    ScalarValue::Int64(i64::try_from(floor(n.into())?).map_err(|_| overflow())?)
                }
                ScalarValue::Decimal128(n, p, s) => {
                    goose_ir::decimal::checked(floor(n)?, p, s).map_err(IoError::from)?
                }
                ScalarValue::Utf8(mut s) => {
                    if let Some((end, _)) = s.char_indices().nth(width as usize) {
                        s.truncate(end);
                    }
                    ScalarValue::Utf8(s)
                }
                ScalarValue::Binary(mut b) => {
                    b.truncate(width as usize);
                    ScalarValue::Binary(b)
                }
                _ => return Err(invalid().into()),
            }
        }
        _ => return Err(invalid().into()),
    })
}

pub(super) fn partition_hash(value: &ScalarValue) -> Option<u32> {
    let hash = match value {
        ScalarValue::Int32(value) | ScalarValue::Date32(value) => {
            murmur3(&i64::from(*value).to_le_bytes())
        }
        ScalarValue::Int64(value) | ScalarValue::TimestampMicros(value) => {
            murmur3(&value.to_le_bytes())
        }
        ScalarValue::Decimal128(value, _, _) => {
            murmur3(&goose_ir::decimal::minimal_be_bytes(*value))
        }
        ScalarValue::Utf8(value) => murmur3(value.as_bytes()),
        ScalarValue::Binary(value) => murmur3(value),
        _ => return None,
    };
    Some(hash)
}

fn murmur3(input: &[u8]) -> u32 {
    fn mix(value: u32) -> u32 {
        value
            .wrapping_mul(0xcc9e_2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b87_3593)
    }
    let (words, tail) = input.as_chunks::<4>();
    let mut hash = 0u32;
    for word in words {
        hash ^= mix(u32::from_le_bytes(*word));
        hash = hash
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe654_6b64);
    }
    let mut rest = [0; 4];
    rest[..tail.len()].copy_from_slice(tail);
    hash ^= mix(u32::from_le_bytes(rest));
    hash ^= input.len() as u32;
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85eb_ca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2_ae35);
    hash ^ (hash >> 16)
}

/// Keep partition fields typed in the sink and use Iceberg transform names on the wire.
pub(crate) mod serde_fields {
    use goose_ir::PartitionConfig;
    use goose_ir::PartitionTransform;
    use serde::Deserialize;
    use serde::Deserializer;
    use serde::Serializer;

    pub(crate) fn serialize<S: Serializer>(
        fields: &[PartitionConfig],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(fields.iter().map(|field| {
            (
                &field.source_col,
                &field.partition_field_name,
                field.transform.to_string(),
            )
        }))
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<PartitionConfig>, D::Error> {
        Vec::<(String, String, String)>::deserialize(deserializer)?
            .into_iter()
            .map(|(source_col, partition_field_name, transform)| {
                Ok(PartitionConfig {
                    source_col,
                    partition_field_name,
                    transform: PartitionTransform::parse(&transform).ok_or_else(|| {
                        serde::de::Error::custom("Invalid Iceberg partition transform")
                    })?,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::parse_date32;
    use goose_ir::types::parse_iso_timestamp_micros;

    use super::*;

    #[test]
    fn partition_hash_matches_iceberg_appendix_b() {
        let day = parse_date32("2017-11-16").unwrap();
        let time = parse_iso_timestamp_micros("2017-11-16T22:31:08").unwrap();
        for (value, expected) in [
            (ScalarValue::Int32(34), 2_017_239_379),
            (ScalarValue::Int64(34), 2_017_239_379),
            (ScalarValue::Decimal128(1420, 4, 2), -500_754_589),
            (ScalarValue::Date32(day), -653_330_422),
            (ScalarValue::Int64(81_068_000_000), -662_762_989), // 22:31:08
            (ScalarValue::TimestampMicros(time), -2_047_944_441),
            (ScalarValue::TimestampMicros(time + 1), -1_207_196_810),
            (ScalarValue::Utf8("iceberg".into()), 1_210_000_089),
            (ScalarValue::Binary(vec![0, 1, 2, 3]), -188_683_207),
        ] {
            assert_eq!(partition_hash(&value), Some(expected as u32), "{value:?}");
            assert_eq!(
                transform_value(PartitionTransform::Bucket(31), value).unwrap(),
                ScalarValue::Int32((expected & i32::MAX) % 31),
            );
        }
    }

    #[test]
    fn truncate_at_integer_limits_never_wraps() {
        for value in [ScalarValue::Int32(i32::MIN), ScalarValue::Int64(i64::MIN)] {
            assert_eq!(
                transform_value(PartitionTransform::Truncate(2), value.clone()).unwrap(),
                value
            );
            assert_eq!(
                transform_value(PartitionTransform::Truncate(10), value)
                    .unwrap_err()
                    .code,
                goose_ir::ErrorCode::Overflow
            );
        }
        assert_eq!(
            transform_value(
                PartitionTransform::Truncate(10),
                ScalarValue::Decimal128(-999, 3, 2)
            )
            .unwrap_err()
            .code,
            goose_ir::ErrorCode::Overflow
        );
    }

    #[test]
    fn temporal_offsets_floor_before_the_epoch() {
        for (timestamp, month, day) in [
            (-MICROS_PER_DAY - 1, -1, -2),
            (-1, -1, -1),
            (0, 0, 0),
            (31 * MICROS_PER_DAY, 1, 31),
            (-366 * MICROS_PER_DAY, -13, -366),
        ] {
            for input in [
                ScalarValue::TimestampMicros(timestamp),
                ScalarValue::Date32(day),
            ] {
                assert_eq!(
                    transform_value(PartitionTransform::Month, input.clone()).unwrap(),
                    ScalarValue::Int32(month)
                );
                assert_eq!(
                    transform_value(PartitionTransform::Day, input).unwrap(),
                    ScalarValue::Date32(day)
                );
            }
        }
    }
}
