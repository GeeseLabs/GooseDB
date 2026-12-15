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

//! Value sets for logical proofs and statistical estimates.

use std::cmp::Ordering;

use goose_common::IrError;
use goose_types::DataType;
use goose_types::Schema;
use goose_types::decimal;
use goose_value::ScalarValue;
use stacksafe::stacksafe;

use crate::BinaryOp;
use crate::ColumnStatistics;
use crate::Expr;
use crate::UnaryOp;
use crate::properties::SchemaSlotIndex;

/// Proven value bound for a numeric expression and every intermediate inside it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumericBound {
    /// Closed integer interval `[lo, hi]` with `lo <= hi`.
    Integer(i128, i128),
    /// Maximum absolute decimal coefficient `|coeff| <= max_abs` at `scale`.
    Decimal(i128, i8),
}

/// A boundary immediately before or after a value, or at either limit of the type.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DomainCut {
    Start,
    Before(ScalarValue),
    After(ScalarValue),
    End,
}

impl DomainCut {
    pub(crate) fn value(&self) -> Option<&ScalarValue> {
        match self {
            Self::Before(v) | Self::After(v) => Some(v),
            Self::Start | Self::End => None,
        }
    }

    pub fn cmp_cut(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Start, Self::Start) | (Self::End, Self::End) => Ordering::Equal,
            (Self::Start, _) | (_, Self::End) => Ordering::Less,
            (Self::End, _) | (_, Self::Start) => Ordering::Greater,
            (Self::Before(a) | Self::After(a), Self::Before(b) | Self::After(b)) => a
                .sql_partial_cmp(b)
                .unwrap_or_else(|| a.cmp(b))
                .then_with(|| matches!(self, Self::After(_)).cmp(&matches!(other, Self::After(_)))),
        }
    }
}

fn predicate_literal(value: &ScalarValue, dt: &DataType) -> Option<ScalarValue> {
    if *dt == DataType::Variant {
        return None;
    }
    let from = value.data_type();
    if from == *dt {
        return Some(value.clone());
    }
    let exact = |t: &DataType| t.is_integer() || matches!(t, DataType::Decimal(..));
    if !exact(dt) || !exact(&from) {
        return None;
    }
    let cast = value.cast_to(dt).ok()?;
    cast.sql_partial_cmp(value)?.is_eq().then_some(cast)
}

fn is_nan(value: &ScalarValue) -> bool {
    matches!(value, ScalarValue::Float32(x) if x.is_nan())
        || matches!(value, ScalarValue::Float64(x) if x.is_nan())
}

fn invalid_endpoint(value: &ScalarValue) -> bool {
    value.is_null()
        || is_nan(value)
        || matches!(
            value,
            ScalarValue::Decimal128(coeff, p, s)
                if decimal::checked_coefficient(*coeff, *p, *s).is_err()
        )
}

/// The ordinary values between two ordered cuts of the same type.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ValueRange {
    start: DomainCut,
    end: DomainCut,
}

impl ValueRange {
    pub fn new(start: DomainCut, end: DomainCut) -> Option<Self> {
        let (lo, hi) = (start.value(), end.value());
        if lo.is_some_and(invalid_endpoint)
            || hi.is_some_and(invalid_endpoint)
            || lo
                .zip(hi)
                .is_some_and(|(a, b)| a.data_type() != b.data_type())
        {
            return None;
        }
        start.cmp_cut(&end).is_lt().then_some(Self { start, end })
    }

    pub fn start(&self) -> &DomainCut {
        &self.start
    }

    pub fn end(&self) -> &DomainCut {
        &self.end
    }

    pub fn all() -> Self {
        Self {
            start: DomainCut::Start,
            end: DomainCut::End,
        }
    }

    pub fn point(value: ScalarValue) -> Option<Self> {
        Self::closed(value.clone(), value)
    }

    pub fn closed(lo: ScalarValue, hi: ScalarValue) -> Option<Self> {
        Self::new(DomainCut::Before(lo), DomainCut::After(hi))
    }

    pub fn exact_point(&self) -> Option<&ScalarValue> {
        match (&self.start, &self.end) {
            (DomainCut::Before(a), DomainCut::After(b)) if a == b => Some(a),
            _ => None,
        }
    }

    /// For discrete types, returns `true` iff this range contains at most `max_points`
    /// values and every value satisfies `pred`.
    pub fn all_discrete_points(
        &self,
        dt: &DataType,
        max_points: usize,
        mut pred: impl FnMut(&ScalarValue) -> bool,
    ) -> bool {
        if self.start.value().is_some_and(|v| v.data_type() != *dt)
            || self.end.value().is_some_and(|v| v.data_type() != *dt)
        {
            return false;
        }
        if let Some(pt) = self.exact_point() {
            return max_points > 0 && pred(pt);
        }
        if max_points == 0 {
            return false;
        }
        let Some((min, max)) = discrete_limits(dt) else {
            return false;
        };
        let Some((lo, hi)) = self.closed_ordinals(min, max) else {
            return true;
        };
        let Some(span) = hi.checked_sub(lo).and_then(|d| u128::try_from(d).ok()) else {
            return false;
        };
        if span >= max_points as u128 {
            return false;
        }
        (lo..=hi).all(|ord| pred(&from_ordinal(dt, ord)))
    }

    fn closed_ordinals(&self, min: i128, max: i128) -> Option<(i128, i128)> {
        use DomainCut::*;

        let lo = match &self.start {
            Start => min,
            Before(v) => ordinal(v),
            After(v) => ordinal(v).checked_add(1)?,
            End => return None,
        };
        let hi = match &self.end {
            End => max,
            After(v) => ordinal(v),
            Before(v) => ordinal(v).checked_sub(1)?,
            Start => return None,
        };
        let (lo, hi) = (lo.max(min), hi.min(max));
        (lo <= hi).then_some((lo, hi))
    }
}

fn float32_ordinal(v: f32) -> i128 {
    debug_assert!(!v.is_nan());
    if v == 0.0 {
        0
    } else if v > 0.0 {
        i128::from(v.to_bits())
    } else {
        -i128::from(v.to_bits() & 0x7FFF_FFFF)
    }
}

fn float64_ordinal(v: f64) -> i128 {
    debug_assert!(!v.is_nan());
    if v == 0.0 {
        0
    } else if v > 0.0 {
        i128::from(v.to_bits())
    } else {
        -i128::from(v.to_bits() & 0x7FFF_FFFF_FFFF_FFFF)
    }
}

fn discrete_limits(dt: &DataType) -> Option<(i128, i128)> {
    Some(match dt {
        DataType::Boolean => (0, 1),
        DataType::Date32 => (i32::MIN.into(), i32::MAX.into()),
        DataType::TimestampMicros => (i64::MIN.into(), i64::MAX.into()),
        DataType::Float32 => {
            let max = i128::from(f32::INFINITY.to_bits());
            (-max, max)
        }
        DataType::Float64 => {
            let max = i128::from(f64::INFINITY.to_bits());
            (-max, max)
        }
        DataType::Decimal(p, s) => {
            decimal::decimal_type((*p).into(), (*s).into()).ok()?;
            let max = 10_i128.pow(u32::from(*p)) - 1;
            (-max, max)
        }
        _ => {
            let bits = dt.integer_bits()?;
            if dt.is_signed_integer() {
                let half = 1_i128 << (bits - 1);
                (-half, half - 1)
            } else {
                (0, (1_i128 << bits) - 1)
            }
        }
    })
}

fn ordinal(value: &ScalarValue) -> i128 {
    match value {
        ScalarValue::Boolean(v) => i128::from(*v),
        ScalarValue::Date32(v) => i128::from(*v),
        ScalarValue::TimestampMicros(v) => i128::from(*v),
        ScalarValue::Float32(v) => float32_ordinal(*v),
        ScalarValue::Float64(v) => float64_ordinal(*v),
        ScalarValue::Decimal128(v, ..) => *v,
        _ => value.as_integer().expect("validated discrete endpoint"),
    }
}

fn from_ordinal(dt: &DataType, value: i128) -> ScalarValue {
    match dt {
        DataType::Boolean => ScalarValue::Boolean(value != 0),
        DataType::Date32 => ScalarValue::Date32(value as i32),
        DataType::TimestampMicros => ScalarValue::TimestampMicros(value as i64),
        DataType::Float32 => ScalarValue::Float32(if value >= 0 {
            f32::from_bits(value as u32)
        } else {
            f32::from_bits(((-value) as u32) | (1_u32 << 31))
        }),
        DataType::Float64 => ScalarValue::Float64(if value >= 0 {
            f64::from_bits(value as u64)
        } else {
            f64::from_bits(((-value) as u64) | (1_u64 << 63))
        }),
        DataType::Decimal(p, s) => ScalarValue::Decimal128(value, *p, *s),
        _ => ScalarValue::from_integer(value, dt).expect("ordinal within type limits"),
    }
}

fn lex_empty(dt: &DataType) -> ScalarValue {
    match dt {
        DataType::Utf8 => ScalarValue::Utf8(String::new()),
        DataType::Binary => ScalarValue::Binary(Vec::new()),
        _ => unreachable!("non-lexicographic data type"),
    }
}

fn lex_append_nul(value: &ScalarValue) -> ScalarValue {
    match value {
        ScalarValue::Utf8(s) => {
            let mut next = String::with_capacity(s.len() + 1);
            next.push_str(s);
            next.push('\0');
            ScalarValue::Utf8(next)
        }
        ScalarValue::Binary(b) => {
            let mut next = Vec::with_capacity(b.len() + 1);
            next.extend_from_slice(b);
            next.push(0);
            ScalarValue::Binary(next)
        }
        _ => unreachable!("non-lexicographic scalar"),
    }
}

fn lex_strip_trailing_nul(value: &ScalarValue) -> Option<ScalarValue> {
    match value {
        ScalarValue::Utf8(s) => s
            .strip_suffix('\0')
            .map(|p| ScalarValue::Utf8(p.to_owned())),
        ScalarValue::Binary(b) => b
            .strip_suffix(&[0])
            .map(|p| ScalarValue::Binary(p.to_vec())),
        _ => unreachable!("non-lexicographic scalar"),
    }
}

fn lex_is_empty(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Utf8(s) => s.is_empty(),
        ScalarValue::Binary(b) => b.is_empty(),
        _ => unreachable!("non-lexicographic scalar"),
    }
}

fn normalize_lex_range(dt: &DataType, range: ValueRange) -> Option<ValueRange> {
    let start = match range.start {
        DomainCut::Start => DomainCut::Before(lex_empty(dt)),
        DomainCut::Before(v) => DomainCut::Before(v),
        DomainCut::After(v) => DomainCut::Before(lex_append_nul(&v)),
        DomainCut::End => return None,
    };
    let end = match range.end {
        DomainCut::Start => return None,
        DomainCut::Before(v) => {
            if lex_is_empty(&v) {
                return None;
            }
            match lex_strip_trailing_nul(&v) {
                Some(prev) => DomainCut::After(prev),
                None => DomainCut::Before(v),
            }
        }
        DomainCut::After(v) => DomainCut::After(v),
        DomainCut::End => DomainCut::End,
    };
    start
        .cmp_cut(&end)
        .is_lt()
        .then_some(ValueRange { start, end })
}

fn lex_end_as_next_start(end: &DomainCut) -> DomainCut {
    match end {
        DomainCut::After(v) => DomainCut::Before(lex_append_nul(v)),
        other => other.clone(),
    }
}

/// Normalize validated ranges. Discrete, IEEE-754 float, and lexicographic UTF-8/Binary gaps
/// depend on the successor in the declared type.
fn normalize(dt: &DataType, mut ranges: Vec<ValueRange>) -> Vec<ValueRange> {
    if *dt == DataType::Null {
        return Vec::new();
    }
    if let Some((min, max)) = discrete_limits(dt) {
        let mut intervals: Vec<_> = ranges
            .iter()
            .filter_map(|r| r.closed_ordinals(min, max))
            .collect();
        intervals.sort_unstable();
        intervals.dedup_by(|next, cur| {
            if cur.1.checked_add(1).is_some_and(|limit| next.0 > limit) {
                return false;
            }
            cur.1 = cur.1.max(next.1);
            true
        });
        return intervals
            .into_iter()
            .map(|(lo, hi)| ValueRange {
                start: DomainCut::Before(from_ordinal(dt, lo)),
                end: DomainCut::After(from_ordinal(dt, hi)),
            })
            .collect();
    }
    if matches!(dt, DataType::Utf8 | DataType::Binary) {
        let mut ranges: Vec<_> = ranges
            .into_iter()
            .filter_map(|r| normalize_lex_range(dt, r))
            .collect();
        ranges.sort_unstable_by(|a, b| a.start.cmp_cut(&b.start));
        ranges.dedup_by(|next, cur| {
            let cur_next = lex_end_as_next_start(&cur.end);
            if next.start.cmp_cut(&cur_next).is_gt() {
                return false;
            }
            if next.end.cmp_cut(&cur.end).is_gt() {
                std::mem::swap(&mut cur.end, &mut next.end);
            }
            true
        });
        return ranges;
    }
    ranges.sort_unstable_by(|a, b| a.start.cmp_cut(&b.start));
    ranges.dedup_by(|next, cur| {
        if next.start.cmp_cut(&cur.end).is_gt() {
            return false;
        }
        if next.end.cmp_cut(&cur.end).is_gt() {
            std::mem::swap(&mut cur.end, &mut next.end);
        }
        true
    });
    ranges
}

/// Sorted, disjoint ranges with separate membership for NULL and NaN.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ValueDomain {
    data_type: DataType,
    ranges: Vec<ValueRange>,
    may_be_null: bool,
    may_be_nan: bool,
}

impl ValueDomain {
    pub fn all(data_type: DataType) -> Self {
        Self {
            ranges: normalize(&data_type, vec![ValueRange::all()]),
            may_be_nan: data_type.is_float(),
            data_type,
            may_be_null: true,
        }
    }

    pub fn empty(data_type: DataType) -> Self {
        Self {
            data_type,
            ranges: Vec::new(),
            may_be_null: false,
            may_be_nan: false,
        }
    }

    pub fn null_only(data_type: DataType) -> Self {
        Self {
            may_be_null: true,
            ..Self::empty(data_type)
        }
    }

    pub fn try_from_parts(
        data_type: DataType,
        ranges: Vec<ValueRange>,
        may_be_null: bool,
        may_be_nan: bool,
    ) -> Result<Self, IrError> {
        if let DataType::Decimal(p, s) = data_type {
            decimal::decimal_type(p.into(), s.into())?;
        }
        for range in &ranges {
            for v in [range.start.value(), range.end.value()]
                .into_iter()
                .flatten()
            {
                if invalid_endpoint(v) {
                    return Err(IrError::invalid_plan("NULL or NaN range endpoint"));
                }
                if v.data_type() != data_type {
                    return Err(IrError::type_mismatch(format!(
                        "Expected {data_type} endpoint, got {}",
                        v.data_type()
                    )));
                }
                if let ScalarValue::Decimal128(coeff, p, s) = v {
                    decimal::checked_coefficient(*coeff, *p, *s)?;
                }
            }
            if !range.start.cmp_cut(&range.end).is_lt() {
                return Err(IrError::invalid_plan("Unordered range cuts"));
            }
        }
        Ok(Self {
            ranges: normalize(&data_type, ranges),
            may_be_nan: data_type.is_float() && may_be_nan,
            data_type,
            may_be_null,
        })
    }

    pub fn data_type(&self) -> &DataType {
        &self.data_type
    }

    pub fn ranges(&self) -> &[ValueRange] {
        &self.ranges
    }

    pub fn may_be_null(&self) -> bool {
        self.may_be_null
    }

    pub fn may_be_nan(&self) -> bool {
        self.may_be_nan
    }

    pub fn is_non_null(&self) -> bool {
        !self.may_be_null
    }

    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty() && !self.may_be_null && !self.may_be_nan
    }

    pub fn intersect(&self, other: &Self) -> Self {
        if self.data_type != other.data_type {
            return self.clone();
        }
        let mut ranges = Vec::new();
        let (mut left, mut right) = (self.ranges(), other.ranges());
        while let ([a, rest_a @ ..], [b, rest_b @ ..]) = (left, right) {
            let start = std::cmp::max_by(&a.start, &b.start, |x, y| x.cmp_cut(y));
            let order = a.end.cmp_cut(&b.end);
            let end = if order.is_le() { &a.end } else { &b.end };
            if start.cmp_cut(end).is_lt() {
                ranges.push(ValueRange {
                    start: start.clone(),
                    end: end.clone(),
                });
            }
            if order.is_le() {
                left = rest_a;
            }
            if order.is_ge() {
                right = rest_b;
            }
        }
        Self {
            data_type: self.data_type.clone(),
            ranges,
            may_be_null: self.may_be_null && other.may_be_null,
            may_be_nan: self.may_be_nan && other.may_be_nan,
        }
    }

    pub fn union(&self, other: &Self) -> Self {
        if self.data_type != other.data_type {
            return Self::all(self.data_type.clone());
        }
        let ranges = [self.ranges(), other.ranges()].concat();
        Self {
            data_type: self.data_type.clone(),
            ranges: normalize(&self.data_type, ranges),
            may_be_null: self.may_be_null || other.may_be_null,
            may_be_nan: self.may_be_nan || other.may_be_nan,
        }
    }

    /// Set complement flips NULL membership. SQL predicate negation keeps NULL unknown.
    pub fn complement(&self) -> Self {
        let mut ranges = Vec::new();
        let mut start = DomainCut::Start;
        for range in &self.ranges {
            if let Some(gap) = ValueRange::new(start, range.start.clone()) {
                ranges.push(gap);
            }
            start = range.end.clone();
        }
        if let Some(gap) = ValueRange::new(start, DomainCut::End) {
            ranges.push(gap);
        }
        Self {
            data_type: self.data_type.clone(),
            ranges: normalize(&self.data_type, ranges),
            may_be_null: !self.may_be_null,
            may_be_nan: self.data_type.is_float() && !self.may_be_nan,
        }
    }

    pub fn is_subset_of(&self, other: &Self) -> bool {
        if self.data_type != other.data_type
            || (self.may_be_null && !other.may_be_null)
            || (self.may_be_nan && !other.may_be_nan)
        {
            return false;
        }
        let mut covers = other.ranges.iter().peekable();
        self.ranges.iter().all(|r| {
            while covers
                .peek()
                .is_some_and(|c| c.end.cmp_cut(&r.start).is_le())
            {
                covers.next();
            }
            covers
                .peek()
                .is_some_and(|c| c.start.cmp_cut(&r.start).is_le() && c.end.cmp_cut(&r.end).is_ge())
        })
    }
}

// Only operations that preserve the source of the information belong here.
macro_rules! domain_operations {
    () => {
        pub fn new(domain: ValueDomain) -> Self {
            Self(domain)
        }

        pub fn all(data_type: DataType) -> Self {
            Self(ValueDomain::all(data_type))
        }

        pub fn empty(data_type: DataType) -> Self {
            Self(ValueDomain::empty(data_type))
        }

        pub fn null_only(data_type: DataType) -> Self {
            Self(ValueDomain::null_only(data_type))
        }

        pub fn data_type(&self) -> &DataType {
            self.0.data_type()
        }

        pub fn ranges(&self) -> &[ValueRange] {
            self.0.ranges()
        }

        pub fn may_be_null(&self) -> bool {
            self.0.may_be_null()
        }

        pub fn may_be_nan(&self) -> bool {
            self.0.may_be_nan()
        }

        pub fn is_non_null(&self) -> bool {
            self.0.is_non_null()
        }

        pub fn is_empty(&self) -> bool {
            self.0.is_empty()
        }

        pub fn intersect(&self, other: &Self) -> Self {
            Self(self.0.intersect(&other.0))
        }

        pub fn union(&self, other: &Self) -> Self {
            Self(self.0.union(&other.0))
        }

        pub fn is_subset_of(&self, other: &Self) -> bool {
            self.0.is_subset_of(&other.0)
        }
    };
}

/// A logical guarantee that can justify semantic rewrites and overflow proofs.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProvenDomain(ValueDomain);

impl ProvenDomain {
    domain_operations!();

    /// Resolve one column and the inputs for which the predicate evaluates to TRUE.
    /// Under NOT we request the FALSE set instead. UNKNOWN belongs to neither set.
    pub fn from_predicate(expr: &Expr, schema: &Schema) -> Option<(usize, Self)> {
        Self::predicate(expr, schema, false, &|e| {
            crate::properties::column_slot(e, schema)
        })
    }

    /// Reuse the input binding index when deriving several restrictions.
    pub fn from_predicate_with_index(
        expr: &Expr,
        index: &SchemaSlotIndex<'_>,
    ) -> Option<(usize, Self)> {
        Self::predicate(expr, index.schema(), false, &|e| index.unique_slot(e))
    }

    #[stacksafe]
    fn predicate(
        term: &Expr,
        schema: &Schema,
        negate: bool,
        resolve: &impl Fn(&Expr) -> Option<usize>,
    ) -> Option<(usize, Self)> {
        let column = |e: &Expr| {
            let i = resolve(e)?;
            Some((i, &schema.field(i).data_type))
        };
        match term {
            Expr::Alias { expr, .. } => Self::predicate(expr, schema, negate, resolve),
            Expr::UnaryExpr {
                op: UnaryOp::Not,
                expr,
                ..
            } => Self::predicate(expr, schema, !negate, resolve),
            Expr::IsNull(e) | Expr::IsNotNull(e) => {
                let (i, dt) = column(e)?;
                let null = Self::null_only(dt.clone());
                Some((
                    i,
                    if matches!(term, Expr::IsNull(_)) ^ negate {
                        null
                    } else {
                        null.complement()
                    },
                ))
            }
            Expr::BinaryExpr {
                left, op, right, ..
            } if op.is_logical() => {
                let (i, a) = Self::predicate(left, schema, negate, resolve)?;
                let (j, b) = Self::predicate(right, schema, negate, resolve)?;
                // Callers may replace a filter with its exact truth set. Decline
                // fragmented logical chains instead of widening that truth set.
                let limit = crate::properties::MAX_DOMAIN_RANGES;
                if i != j || a.ranges().len() > limit || b.ranges().len() > limit {
                    return None;
                }
                let combined = if (*op == BinaryOp::And) ^ negate {
                    a.intersect(&b)
                } else {
                    a.union(&b)
                };
                (combined.ranges().len() <= limit).then_some((i, combined))
            }
            Expr::BinaryExpr {
                left, op, right, ..
            } if op.is_comparison() => {
                let (col, op, lit) = if matches!(**left, Expr::Column { .. }) {
                    (left, *op, right)
                } else {
                    (right, op.flip_comparison()?, left)
                };
                let (i, dt) = column(col)?;
                Some((i, Self::from_comparison(dt, op, lit, negate)?))
            }
            Expr::InList {
                expr,
                list,
                negated,
            } if !list.is_empty() => {
                let (i, dt) = column(expr)?;
                Some((i, Self::from_in_list(dt, list, negate ^ negated)?))
            }
            Expr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let (i, dt) = column(expr)?;
                Some((i, Self::from_between(dt, low, high, negate ^ negated)?))
            }
            _ => None,
        }
    }

    fn from_between(dt: &DataType, low: &Expr, high: &Expr, negate: bool) -> Option<Self> {
        let a = Self::from_comparison(dt, BinaryOp::GtEq, low, negate)?;
        let b = Self::from_comparison(dt, BinaryOp::LtEq, high, negate)?;
        Some(if negate { a.union(&b) } else { a.intersect(&b) })
    }

    fn from_in_list(dt: &DataType, list: &[Expr], negate: bool) -> Option<Self> {
        let mut ranges = Vec::with_capacity(list.len());
        let (mut null, mut nan) = (false, false);
        for item in list {
            let Expr::Literal(v) = item else { return None };
            if v.is_null() {
                null = true;
                continue;
            }
            let value = predicate_literal(v, dt)?;
            if is_nan(&value) {
                nan = true;
            } else {
                ranges.push(ValueRange::point(value)?);
            }
        }
        if negate && null {
            return Some(Self::empty(dt.clone()));
        }
        Self::comparison_set(dt, ranges, nan, negate)
    }

    fn from_comparison(dt: &DataType, op: BinaryOp, lit: &Expr, negate: bool) -> Option<Self> {
        use BinaryOp::*;
        use DomainCut::*;
        let Expr::Literal(v) = lit else { return None };
        if v.is_null() {
            return Some(Self::empty(dt.clone()));
        }
        let value = predicate_literal(v, dt)?;
        // Build =, < and <=. The other comparisons invert membership on non-NULL values.
        let invert = negate ^ matches!(op, NotEq | GtEq | Gt);
        if is_nan(&value) {
            let ordinary = matches!(op, Lt | GtEq | LtEq | Gt);
            let nan = matches!(op, Eq | NotEq | LtEq | Gt);
            return Self::comparison_set(
                dt,
                ordinary.then(ValueRange::all).into_iter().collect(),
                nan,
                invert,
            );
        }
        let range = match op {
            Eq | NotEq => ValueRange::point(value),
            Lt | GtEq => ValueRange::new(Start, Before(value)),
            LtEq | Gt => ValueRange::new(Start, After(value)),
            _ => None,
        }?;
        Self::comparison_set(dt, vec![range], false, invert)
    }

    fn comparison_set(
        dt: &DataType,
        ranges: Vec<ValueRange>,
        nan: bool,
        invert: bool,
    ) -> Option<Self> {
        // Include NULL before complementing so the result always excludes NULL.
        let domain = ValueDomain::try_from_parts(dt.clone(), ranges, invert, nan).ok()?;
        Some(Self(if invert { domain.complement() } else { domain }))
    }

    pub fn as_value_domain(&self) -> &ValueDomain {
        &self.0
    }

    pub fn into_value_domain(self) -> ValueDomain {
        self.0
    }

    pub fn complement(&self) -> Self {
        Self(self.0.complement())
    }

    pub fn singleton_literal(&self) -> Option<ScalarValue> {
        if self.may_be_null()
            || self.may_be_nan()
            || !crate::properties::is_substitutable_eq_type(self.data_type())
        {
            return None;
        }
        let [range] = self.ranges() else {
            return None;
        };
        range.exact_point().cloned()
    }

    /// Enclose all non-null values using the outermost canonical closed endpoints.
    pub fn to_numeric_bound(&self) -> Option<NumericBound> {
        let ranges = self.ranges();
        let (DomainCut::Before(lo), DomainCut::After(hi)) =
            (ranges.first()?.start(), ranges.last()?.end())
        else {
            return None;
        };
        match self.data_type() {
            DataType::Decimal(_, scale) => {
                let max_abs = ordinal(lo).abs().max(ordinal(hi).abs());
                Some(NumericBound::Decimal(max_abs, *scale))
            }
            dt if dt.is_integer() => Some(NumericBound::Integer(ordinal(lo), ordinal(hi))),
            _ => None,
        }
    }

    pub fn to_observed(&self) -> ObservedDomain {
        ObservedDomain::from_proven(self)
    }
}

/// Statistics for estimation and pruning. Only logical proofs can authorize rewrites.
///
/// ```compile_fail
/// use goose_types::DataType;
/// use goose_ir::domain::ObservedDomain;
/// use goose_ir::domain::ProvenDomain;
/// let obs = ObservedDomain::all(DataType::Int64);
/// let p = ProvenDomain::new(obs.0);
/// ```
///
/// ```compile_fail
/// use goose_types::DataType;
/// use goose_ir::domain::ObservedDomain;
/// ObservedDomain::all(DataType::Int64).to_numeric_bound();
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedDomain(ValueDomain);

impl ObservedDomain {
    domain_operations!();

    /// Numeric bounds describe ordinary values only. Missing counts cannot exclude NaN.
    pub fn from_stats(dt: &DataType, stats: &ColumnStatistics, rows: u64) -> Self {
        let nulls = stats.null_count.unwrap_or(0);
        let nans = if dt.is_float() {
            stats.nan_count.unwrap_or(0)
        } else {
            0
        };
        let ordinary = if stats.min_value.is_none()
            && stats.max_value.is_none()
            && nulls.checked_add(nans) == Some(rows)
        {
            vec![]
        } else {
            let start = stats
                .min_value
                .clone()
                .map_or(DomainCut::Start, DomainCut::Before);
            let end = stats
                .max_value
                .clone()
                .map_or(DomainCut::End, DomainCut::After);
            vec![ValueRange::new(start, end).unwrap_or_else(ValueRange::all)]
        };
        let nullable = stats.null_count != Some(0) && nans < rows;
        let nan = stats.nan_count != Some(0) && nulls < rows;
        Self(
            ValueDomain::try_from_parts(dt.clone(), ordinary, nullable, nan)
                .unwrap_or_else(|_| ValueDomain::all(dt.clone())),
        )
    }

    pub fn from_proven(proven: &ProvenDomain) -> Self {
        Self(proven.as_value_domain().clone())
    }
}

#[cfg(test)]
mod tests {
    use goose_value::ScalarValue::Boolean;
    use goose_value::ScalarValue::Decimal128;
    use goose_value::ScalarValue::Int64;
    use goose_variant::VariantValue;

    use super::DomainCut::*;
    use super::*;

    fn closed(lo: i64, hi: i64) -> ValueRange {
        ValueRange::closed(Int64(lo), Int64(hi)).unwrap()
    }

    fn domain(dt: DataType, ranges: Vec<ValueRange>) -> ProvenDomain {
        ProvenDomain::new(ValueDomain::try_from_parts(dt, ranges, false, false).unwrap())
    }

    fn point(v: ScalarValue) -> ProvenDomain {
        domain(v.data_type(), vec![ValueRange::point(v).unwrap()])
    }

    #[test]
    fn rejects_invalid_cuts_and_checks_both_endpoints() {
        assert!(ValueRange::new(End, Start).is_none());
        assert!(ValueRange::new(Before(Int64(1)), Before(Int64(1))).is_none());
        assert!(ValueRange::closed(Int64(1), ScalarValue::Int32(2)).is_none());
        for v in [
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Float32(f32::NAN),
            ScalarValue::Float64(f64::NAN),
            Decimal128(100, 2, 0),
            Decimal128(-100, 2, 0),
            Decimal128(1, 39, 0),
        ] {
            assert!(ValueRange::point(v.clone()).is_none());
            assert!(ValueRange::new(Start, Before(v.clone())).is_none());
            assert!(ValueRange::new(After(v.clone()), End).is_none());
            // Exercise the domain boundary independently of the public range constructor.
            let range = ValueRange {
                start: Start,
                end: Before(v.clone()),
            };
            assert!(ValueDomain::try_from_parts(v.data_type(), vec![range], false, false).is_err());
        }
        let dt = DataType::Decimal(5, 2);
        for v in [Int64(0), Decimal128(1, 4, 2), Decimal128(1, 5, 1)] {
            for r in [
                ValueRange::new(Start, Before(v.clone())).unwrap(),
                ValueRange::new(After(v), End).unwrap(),
            ] {
                assert!(ValueDomain::try_from_parts(dt.clone(), vec![r], false, false).is_err());
            }
        }
        assert!(
            ValueDomain::try_from_parts(DataType::Decimal(39, 0), vec![], false, false).is_err()
        );
    }

    #[test]
    fn discrete_gaps_and_adjacency_use_the_declared_type() {
        let ints = |r| domain(DataType::Int64, vec![r]);
        for r in [
            ValueRange::new(After(Int64(1)), Before(Int64(2))).unwrap(),
            ValueRange::new(After(Int64(i64::MAX)), End).unwrap(),
            ValueRange::new(Start, Before(Int64(i64::MIN))).unwrap(),
        ] {
            assert!(ints(r).is_empty());
        }
        let one = point(Int64(1));
        let pair = one.union(&point(Int64(2)));
        assert_eq!(pair, ints(closed(1, 2)));
        assert!(ints(closed(1, 2)).is_subset_of(&pair));
        assert_eq!(one.complement().complement(), one);
        let full = ValueDomain::try_from_parts(
            DataType::Int64,
            vec![closed(i64::MIN, i64::MAX)],
            true,
            true,
        )
        .unwrap();
        assert_eq!(full, ValueDomain::all(DataType::Int64));
        assert!(!full.may_be_nan());
        assert_eq!(
            ProvenDomain::new(full).to_numeric_bound(),
            Some(NumericBound::Integer(i64::MIN.into(), i64::MAX.into()))
        );
        let both = point(Boolean(false)).union(&point(Boolean(true)));
        assert_eq!(
            both.union(&ProvenDomain::null_only(DataType::Boolean)),
            ProvenDomain::all(DataType::Boolean)
        );
        for dt in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Date32,
            DataType::TimestampMicros,
            DataType::Decimal(38, 2),
        ] {
            let all = ProvenDomain::all(dt.clone());
            assert!(all.complement().is_empty());
            assert_eq!(all, ProvenDomain::empty(dt).complement());
        }
    }

    #[test]
    fn disjoint_ranges_preserve_gaps_and_enclose_every_value() {
        let ints = |rs| domain(DataType::Int64, rs);
        let a = ints(vec![closed(7, 10), closed(1, 3), closed(2, 2)]);
        let b = ints(vec![closed(3, 8), closed(12, 13)]);
        let common = a.intersect(&b);
        assert_eq!(common, ints(vec![closed(3, 3), closed(7, 8)]));
        assert_eq!(a.union(&b), ints(vec![closed(1, 10), closed(12, 13)]));
        assert!(common.is_subset_of(&a));
        assert!(!ints(vec![closed(2, 8)]).is_subset_of(&a));
        assert!(a.intersect(&a.complement()).is_empty());
        assert_eq!(a.complement().complement(), a);
        assert_eq!(a.to_numeric_bound(), Some(NumericBound::Integer(1, 10)));
        assert_eq!(a.to_observed().ranges(), a.ranges());
        let other = point(Boolean(true));
        assert_eq!(a.intersect(&other), a);
        assert_eq!(a.union(&other), ProvenDomain::all(DataType::Int64));
        assert!(!a.is_subset_of(&other));
    }

    #[test]
    fn decimal_bounds_use_whole_coefficients() {
        let dt = DataType::Decimal(5, 2);
        let open = |hi| {
            let r = ValueRange::new(After(Decimal128(100, 5, 2)), Before(Decimal128(hi, 5, 2)));
            domain(dt.clone(), vec![r.unwrap()])
        };
        assert!(open(101).is_empty());
        assert_eq!(
            open(105).to_numeric_bound(),
            Some(NumericBound::Decimal(104, 2))
        );
        assert_eq!(
            ProvenDomain::all(dt).to_numeric_bound(),
            Some(NumericBound::Decimal(99_999, 2))
        );
    }

    #[test]
    fn special_values_and_literal_substitution() {
        for v in [Int64(42), ScalarValue::Utf8("goose".into())] {
            let p = point(v.clone());
            let null = ProvenDomain::null_only(v.data_type());
            assert_eq!(p.singleton_literal(), Some(v));
            assert_eq!(p.union(&null).singleton_literal(), None);
            assert_eq!(p.union(&null).intersect(&p.complement()), null);
        }
        for v in [
            ScalarValue::Float32(-0.0),
            ScalarValue::Float64(0.0),
            ScalarValue::Variant(VariantValue::int(1)),
        ] {
            let p = point(v);
            assert_eq!(p.singleton_literal(), None);
            assert_eq!(p.complement().may_be_nan(), p.data_type().is_float());
            assert_eq!(p.complement().complement(), p);
        }
        let nan = ValueDomain::try_from_parts(DataType::Float64, vec![], false, true).unwrap();
        assert!(!nan.is_empty());
        assert_eq!(
            nan.union(&nan.complement()),
            ValueDomain::all(DataType::Float64)
        );
        // Floating-point extrema and IEEE-754 adjacency: [-inf, +inf] covers all non-NaN non-NULL
        // floats, impossible open gaps collapse to empty, and adjacent representable floats merge.
        for (dt, neg_inf, min_fin, max_fin, pos_inf) in [
            (
                DataType::Float32,
                ScalarValue::Float32(f32::NEG_INFINITY),
                ScalarValue::Float32(f32::MIN),
                ScalarValue::Float32(f32::MAX),
                ScalarValue::Float32(f32::INFINITY),
            ),
            (
                DataType::Float64,
                ScalarValue::Float64(f64::NEG_INFINITY),
                ScalarValue::Float64(f64::MIN),
                ScalarValue::Float64(f64::MAX),
                ScalarValue::Float64(f64::INFINITY),
            ),
        ] {
            let full_float = ValueDomain::try_from_parts(
                dt.clone(),
                vec![ValueRange::closed(neg_inf.clone(), pos_inf.clone()).unwrap()],
                true,
                true,
            )
            .unwrap();
            assert_eq!(full_float, ValueDomain::all(dt.clone()));
            assert!(full_float.complement().is_empty());
            for impossible in [
                ValueRange::new(Start, Before(neg_inf.clone())).unwrap(),
                ValueRange::new(After(pos_inf.clone()), End).unwrap(),
                ValueRange::new(After(neg_inf.clone()), Before(min_fin.clone())).unwrap(),
                ValueRange::new(After(max_fin.clone()), Before(pos_inf.clone())).unwrap(),
            ] {
                assert!(
                    ValueDomain::try_from_parts(dt.clone(), vec![impossible], false, false)
                        .unwrap()
                        .is_empty()
                );
            }
            assert_eq!(
                point(max_fin.clone()).union(&point(pos_inf.clone())),
                domain(
                    dt.clone(),
                    vec![ValueRange::closed(max_fin, pos_inf.clone()).unwrap()]
                )
            );
            assert_eq!(
                point(neg_inf.clone()).union(&point(min_fin.clone())),
                domain(
                    dt.clone(),
                    vec![ValueRange::closed(neg_inf.clone(), min_fin).unwrap()]
                )
            );
            for inf in [neg_inf, pos_inf] {
                let p = point(inf.clone());
                assert_eq!(p.ranges()[0].exact_point(), Some(&inf));
                assert_eq!(p.complement().complement(), p);
            }
        }
        // Adjacent subnormals across signed zero merge into one contiguous range, and open gaps
        // between consecutive representable floats are empty.
        let neg_sub = ScalarValue::Float64(-f64::from_bits(1));
        let pos_sub = ScalarValue::Float64(f64::from_bits(1));
        let across_zero = point(neg_sub.clone())
            .union(&point(ScalarValue::Float64(-0.0)))
            .union(&point(pos_sub.clone()));
        assert_eq!(
            across_zero,
            domain(
                DataType::Float64,
                vec![ValueRange::closed(neg_sub, pos_sub).unwrap()]
            )
        );
        let one_next = ScalarValue::Float64(1.0_f64.next_up());
        assert!(
            domain(
                DataType::Float64,
                vec![ValueRange::new(After(ScalarValue::Float64(1.0)), Before(one_next)).unwrap()]
            )
            .is_empty()
        );

        // UTF-8 and Binary lexicographic minimum ("") and append-NUL successor: impossible gaps
        // collapse to empty, adjacent values merge, and singleton recognition is preserved.
        for (dt, empty_val, a, a_nul, a_nul2) in [
            (
                DataType::Utf8,
                ScalarValue::Utf8(String::new()),
                ScalarValue::Utf8("a".into()),
                ScalarValue::Utf8("a\0".into()),
                ScalarValue::Utf8("a\0\0".into()),
            ),
            (
                DataType::Binary,
                ScalarValue::Binary(Vec::new()),
                ScalarValue::Binary(b"a".to_vec()),
                ScalarValue::Binary(b"a\0".to_vec()),
                ScalarValue::Binary(b"a\0\0".to_vec()),
            ),
        ] {
            let empty_dom = ProvenDomain::empty(dt.clone());
            for impossible in [
                ValueRange::new(Start, Before(empty_val.clone())).unwrap(),
                ValueRange::new(After(a.clone()), Before(a_nul.clone())).unwrap(),
            ] {
                let d = domain(dt.clone(), vec![impossible]);
                assert!(d.is_empty());
                assert!(d.is_subset_of(&empty_dom));
            }
            let open_singleton = domain(
                dt.clone(),
                vec![ValueRange::new(After(a.clone()), Before(a_nul2)).unwrap()],
            );
            assert_eq!(open_singleton, point(a_nul.clone()));
            assert_eq!(open_singleton.singleton_literal(), Some(a_nul.clone()));

            assert_eq!(
                point(a.clone()).union(&point(a_nul.clone())),
                domain(
                    dt.clone(),
                    vec![ValueRange::closed(a.clone(), a_nul).unwrap()]
                )
            );
            for v in [empty_val, a] {
                let p = point(v.clone());
                assert_eq!(p.singleton_literal(), Some(v));
                assert_eq!(p.complement().complement(), p);
            }
            let all_lex = ProvenDomain::all(dt.clone());
            assert!(all_lex.complement().is_empty());
            assert_eq!(empty_dom.complement(), all_lex);
        }
    }
}
