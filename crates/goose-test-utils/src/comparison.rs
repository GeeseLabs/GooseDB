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

//! Typed result comparison contract for test and verification harnesses.
//!
//! Every column compares exactly unless a [`ResultPolicy`] names it with a bounded
//! [`Comparison`]. Schemas, column counts, row counts, nullability and values are checked
//! independently. Integers, decimals, strings, binaries, booleans and temporal values never
//! pass through a float. Ordered results compare positionally. Unordered results compare as
//! multisets: rows are grouped by their exactly compared columns under a total typed order,
//! and bounded columns are matched one to one inside each group, so duplicates keep their
//! multiplicity and an approximate relation is never used to sort.
//!
//! Floats follow the SQL contract by default: `NaN` equals `NaN` and `-0.0` equals `0.0`.
//! [`FloatIdentity::Bits`] instead requires identical bit patterns for lossless codec checks.
//! Infinities must match in sign and a `NaN` never matches a finite value under any policy.

use std::cmp::Ordering;
use std::fmt;
use std::fmt::Write as _;

use goose_types::DataType;
use goose_types::Schema;
use goose_types::types::canonical_f64_bits;
use goose_value::ScalarValue;
use goose_vector::RowVector;

use crate::TestUtilError;

/// Accepted numerical error for one result column.
///
/// `Exact` is the default for every column. A bounded comparison applies only to a
/// floating-point column whose value depends on an arbitrary reduction order or on a
/// platform math library, and must state why in `justification`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Comparison {
    /// Zero numerical error under the selected [`FloatIdentity`].
    Exact,
    /// At most `max` units in the last place between the expected and actual float.
    Ulp {
        max: u32,
        justification: &'static str,
    },
    /// `|actual - expected| <= max * |expected|`, with no absolute floor near zero.
    Relative {
        max: f64,
        justification: &'static str,
    },
}

impl Comparison {
    /// Rejects malformed bounds before any value is compared.
    pub fn validate(&self) -> Result<(), TestUtilError> {
        match *self {
            Self::Exact => Ok(()),
            Self::Ulp { justification, .. } if justification.trim().is_empty() => Err(
                TestUtilError::internal("Ulp comparison requires a justification"),
            ),
            Self::Ulp { max: 0, .. } => Err(TestUtilError::internal(
                "Ulp comparison with max 0 is Comparison::Exact",
            )),
            Self::Ulp { .. } => Ok(()),
            Self::Relative { justification, .. } if justification.trim().is_empty() => Err(
                TestUtilError::internal("Relative comparison requires a justification"),
            ),
            Self::Relative { max, .. } if !(max.is_finite() && max > 0.0 && max < 1.0) => {
                Err(TestUtilError::internal(format!(
                    "Relative comparison bound must be finite and in (0, 1), got {max:?}"
                )))
            }
            Self::Relative { .. } => Ok(()),
        }
    }

    pub fn is_exact(&self) -> bool {
        matches!(self, Self::Exact)
    }
}

impl fmt::Display for Comparison {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exact => f.write_str("Exact"),
            Self::Ulp { max, justification } => write!(f, "Ulp(max={max}; {justification})"),
            Self::Relative { max, justification } => {
                write!(f, "Relative(max={max:e}; {justification})")
            }
        }
    }
}

/// How two floats with the same numerical value are told apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FloatIdentity {
    /// SQL value semantics: every `NaN` is equal and `-0.0 == 0.0`.
    #[default]
    Sql,
    /// Identical bit patterns, for lossless codec and wire round trips.
    Bits,
}

/// Whether row positions are part of the contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowOrder {
    Ordered,
    Unordered,
}

/// The comparison applied to one column, by zero-based position.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ColumnPolicy {
    pub column: usize,
    pub comparison: Comparison,
}

/// Row order, float identity and the per-column exceptions to exact comparison.
#[derive(Debug, Clone, PartialEq)]
pub struct ResultPolicy {
    order: RowOrder,
    identity: FloatIdentity,
    columns: Vec<ColumnPolicy>,
}

impl ResultPolicy {
    pub fn new(order: RowOrder) -> Self {
        Self {
            order,
            identity: FloatIdentity::Sql,
            columns: Vec::new(),
        }
    }

    pub fn ordered() -> Self {
        Self::new(RowOrder::Ordered)
    }

    pub fn unordered() -> Self {
        Self::new(RowOrder::Unordered)
    }

    /// Requires identical float bit patterns instead of SQL value equality.
    pub fn bitwise(mut self) -> Self {
        self.identity = FloatIdentity::Bits;
        self
    }

    /// Replaces the comparison for one column.
    pub fn with_column(mut self, column: usize, comparison: Comparison) -> Self {
        self.columns.retain(|policy| policy.column != column);
        self.columns.push(ColumnPolicy { column, comparison });
        self
    }

    pub fn order(&self) -> RowOrder {
        self.order
    }

    pub fn identity(&self) -> FloatIdentity {
        self.identity
    }

    pub fn column_policies(&self) -> &[ColumnPolicy] {
        &self.columns
    }

    pub fn comparison(&self, column: usize) -> Comparison {
        self.columns
            .iter()
            .find(|policy| policy.column == column)
            .map_or(Comparison::Exact, |policy| policy.comparison)
    }

    fn validate(&self, width: usize) -> Result<(), TestUtilError> {
        for policy in &self.columns {
            policy.comparison.validate()?;
            if policy.column >= width {
                return Err(TestUtilError::internal(format!(
                    "policy names column {} but the result has {width} columns",
                    policy.column
                )));
            }
            if self.identity == FloatIdentity::Bits && !policy.comparison.is_exact() {
                return Err(TestUtilError::internal(format!(
                    "bitwise comparison cannot apply {} to column {}",
                    policy.comparison, policy.column
                )));
            }
        }
        Ok(())
    }

    fn validate_types(&self, types: &[Option<DataType>]) -> Result<(), TestUtilError> {
        for policy in &self.columns {
            if policy.comparison.is_exact() {
                continue;
            }
            if let Some(Some(data_type)) = types.get(policy.column)
                && !data_type.is_float()
            {
                return Err(TestUtilError::type_mismatch(format!(
                    "{} applies only to floating-point columns; column {} is {data_type}",
                    policy.comparison, policy.column
                )));
            }
        }
        Ok(())
    }
}

/// Compares two schemas field by field: names, types and nullability.
pub fn compare_schemas(expected: &Schema, actual: &Schema) -> Result<(), TestUtilError> {
    if expected.fields.len() != actual.fields.len() {
        return Err(TestUtilError::type_mismatch(format!(
            "column count mismatch: expected {}, actual {}",
            expected.fields.len(),
            actual.fields.len()
        )));
    }
    for (index, (e, a)) in expected.fields.iter().zip(&actual.fields).enumerate() {
        if e.name != a.name || e.data_type != a.data_type || e.nullable != a.nullable {
            return Err(TestUtilError::type_mismatch(format!(
                "schema mismatch at column {index}: expected {}:{}:{}, actual {}:{}:{}",
                e.name,
                e.data_type,
                nullability(e.nullable),
                a.name,
                a.data_type,
                nullability(a.nullable)
            )));
        }
    }
    Ok(())
}

fn nullability(nullable: bool) -> &'static str {
    if nullable { "null" } else { "notnull" }
}

/// Compares two batch sequences: schema first, then the rows under `policy`.
pub fn compare_batches(
    expected: &[RowVector],
    actual: &[RowVector],
    policy: &ResultPolicy,
) -> Result<(), TestUtilError> {
    let expected_schema = batches_schema(expected)?;
    let actual_schema = batches_schema(actual)?;
    if let (Some(e), Some(a)) = (&expected_schema, &actual_schema) {
        compare_schemas(e, a)?;
        let types: Vec<_> = e.fields.iter().map(|f| Some(f.data_type.clone())).collect();
        policy.validate_types(&types)?;
    }
    compare_rows(&batch_rows(expected), &batch_rows(actual), policy)
}

fn batches_schema(batches: &[RowVector]) -> Result<Option<Schema>, TestUtilError> {
    let Some(first) = batches.first() else {
        return Ok(None);
    };
    for batch in &batches[1..] {
        compare_schemas(&first.schema, &batch.schema)?;
    }
    Ok(Some(first.schema.as_ref().clone()))
}

fn batch_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    batches
        .iter()
        .flat_map(|batch| {
            let batch = batch.compact();
            (0..batch.num_rows)
                .map(|row| batch.get_row(row))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Compares two typed row sets under `policy`.
pub fn compare_rows(
    expected: &[Vec<ScalarValue>],
    actual: &[Vec<ScalarValue>],
    policy: &ResultPolicy,
) -> Result<(), TestUtilError> {
    let width = expected.first().or(actual.first()).map_or(0, Vec::len);
    policy.validate(width)?;
    for (side, rows) in [("expected", expected), ("actual", actual)] {
        if let Some((index, row)) = rows.iter().enumerate().find(|(_, r)| r.len() != width) {
            return Err(TestUtilError::type_mismatch(format!(
                "column count mismatch: {side} row {index} has {} columns, expected {width}",
                row.len()
            )));
        }
    }
    let types: Vec<_> = (0..width)
        .map(|column| {
            expected
                .iter()
                .chain(actual)
                .find_map(|row| (!row[column].is_null()).then(|| row[column].data_type()))
        })
        .collect();
    policy.validate_types(&types)?;
    if expected.len() != actual.len() {
        return Err(TestUtilError::internal(format!(
            "row count mismatch: expected {}, actual {}\n{}",
            expected.len(),
            actual.len(),
            render_sides(expected, actual)
        )));
    }
    match policy.order {
        RowOrder::Ordered => {
            for (index, (e, a)) in expected.iter().zip(actual).enumerate() {
                compare_row(e, a, policy)
                    .map_err(|err| row_error(&format!("row {index}"), err, expected, actual))?;
            }
            Ok(())
        }
        RowOrder::Unordered => compare_multisets(expected, actual, policy),
    }
}

/// Panics with full diagnostics unless both row sets match under `policy`.
#[track_caller]
pub fn assert_rows_match(
    expected: &[Vec<ScalarValue>],
    actual: &[Vec<ScalarValue>],
    policy: &ResultPolicy,
) {
    if let Err(err) = compare_rows(expected, actual, policy) {
        panic!("{err}");
    }
}

/// Panics with full diagnostics unless both batch sequences match under `policy`.
#[track_caller]
pub fn assert_batches_match(expected: &[RowVector], actual: &[RowVector], policy: &ResultPolicy) {
    if let Err(err) = compare_batches(expected, actual, policy) {
        panic!("{err}");
    }
}

fn compare_row(
    expected: &[ScalarValue],
    actual: &[ScalarValue],
    policy: &ResultPolicy,
) -> Result<(), TestUtilError> {
    for (column, (e, a)) in expected.iter().zip(actual).enumerate() {
        compare_values(e, a, policy.comparison(column), policy.identity)
            .map_err(|err| TestUtilError::new(err.code, format!("column {column}: {err}")))?;
    }
    Ok(())
}

fn row_error(
    location: &str,
    err: TestUtilError,
    expected: &[Vec<ScalarValue>],
    actual: &[Vec<ScalarValue>],
) -> TestUtilError {
    TestUtilError::new(
        err.code,
        format!(
            "{location}, {}\n{}",
            err.message,
            render_sides(expected, actual)
        ),
    )
}

/// Compares two scalars. Both must be NULL, or both non-NULL with the same type.
pub fn compare_values(
    expected: &ScalarValue,
    actual: &ScalarValue,
    comparison: Comparison,
    identity: FloatIdentity,
) -> Result<(), TestUtilError> {
    match (expected.is_null(), actual.is_null()) {
        (true, true) => return Ok(()),
        (false, false) => {}
        _ => {
            return Err(TestUtilError::internal(format!(
                "nullability mismatch: expected {}, actual {}",
                describe(expected),
                describe(actual)
            )));
        }
    }
    let (expected_type, actual_type) = (expected.data_type(), actual.data_type());
    if expected_type != actual_type {
        return Err(TestUtilError::type_mismatch(format!(
            "type mismatch: expected {} ({expected_type}), actual {} ({actual_type})",
            describe(expected),
            describe(actual)
        )));
    }
    let outcome = match (expected, actual) {
        (ScalarValue::Float64(e), ScalarValue::Float64(a)) => {
            compare_float(Float::F64(*e), Float::F64(*a), comparison, identity)
        }
        (ScalarValue::Float32(e), ScalarValue::Float32(a)) => {
            compare_float(Float::F32(*e), Float::F32(*a), comparison, identity)
        }
        _ if !comparison.is_exact() => {
            return Err(TestUtilError::type_mismatch(format!(
                "{comparison} applies only to floating-point values, got {expected_type}"
            )));
        }
        // `ScalarValue` equality compares decimals by value; the type check above has
        // already required the same precision and scale.
        _ if expected == actual => Ok(()),
        _ => Err(None),
    };
    outcome.map_err(|distance| {
        TestUtilError::internal(format!(
            "value mismatch under {comparison}: expected {}, actual {}{}",
            describe(expected),
            describe(actual),
            distance
                .map(|d: FloatDistance| format!(", {d}"))
                .unwrap_or_default()
        ))
    })
}

#[derive(Clone, Copy)]
enum Float {
    F32(f32),
    F64(f64),
}

impl Float {
    fn value(self) -> f64 {
        match self {
            Self::F32(v) => f64::from(v),
            Self::F64(v) => v,
        }
    }

    fn bits(self) -> u64 {
        match self {
            Self::F32(v) => u64::from(v.to_bits()),
            Self::F64(v) => v.to_bits(),
        }
    }

    /// Position on the number line in units of the type's least precision, with both
    /// zeros at the origin.
    fn ordinal(self) -> i128 {
        let (negative, magnitude) = match self {
            Self::F32(v) => (v.is_sign_negative(), i128::from(v.abs().to_bits())),
            Self::F64(v) => (v.is_sign_negative(), i128::from(v.abs().to_bits())),
        };
        if negative { -magnitude } else { magnitude }
    }
}

/// Numerical distance between two floats of the same type, reported on mismatch.
#[derive(Debug, Clone, Copy)]
struct FloatDistance {
    expected_bits: u64,
    actual_bits: u64,
    ulps: Option<u128>,
    abs_delta: f64,
}

impl fmt::Display for FloatDistance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "expected bits 0x{:016x}, actual bits 0x{:016x}, ulp distance ",
            self.expected_bits, self.actual_bits
        )?;
        match self.ulps {
            Some(ulps) => write!(f, "{ulps}")?,
            None => f.write_str("n/a")?,
        }
        write!(f, ", abs delta {:e}", self.abs_delta)
    }
}

/// Units in the last place between two finite floats of the same width.
pub fn ulp_distance_f64(a: f64, b: f64) -> Option<u128> {
    finite_ulps(Float::F64(a), Float::F64(b))
}

/// Units in the last place between two finite `f32` values.
pub fn ulp_distance_f32(a: f32, b: f32) -> Option<u128> {
    finite_ulps(Float::F32(a), Float::F32(b))
}

fn finite_ulps(a: Float, b: Float) -> Option<u128> {
    (a.value().is_finite() && b.value().is_finite())
        .then(|| (a.ordinal() - b.ordinal()).unsigned_abs())
}

fn compare_float(
    expected: Float,
    actual: Float,
    comparison: Comparison,
    identity: FloatIdentity,
) -> Result<(), Option<FloatDistance>> {
    let (e, a) = (expected.value(), actual.value());
    let identical = match identity {
        FloatIdentity::Bits => expected.bits() == actual.bits(),
        FloatIdentity::Sql => canonical_f64_bits(e) == canonical_f64_bits(a),
    };
    if identical {
        return Ok(());
    }
    let ulps = finite_ulps(expected, actual);
    let distance = FloatDistance {
        expected_bits: expected.bits(),
        actual_bits: actual.bits(),
        ulps,
        abs_delta: (a - e).abs(),
    };
    // NaN, infinities and (under bitwise identity) signed zeros never fall within a bound.
    let within = identity == FloatIdentity::Sql
        && match (comparison, ulps) {
            (_, None) | (Comparison::Exact, _) => false,
            (Comparison::Ulp { max, .. }, Some(ulps)) => ulps <= u128::from(max),
            (Comparison::Relative { max, .. }, Some(_)) => (a - e).abs() <= max * e.abs(),
        };
    if within { Ok(()) } else { Err(Some(distance)) }
}

/// Full-precision rendering for diagnostics: the shortest round-trip text, the type, and the
/// bit pattern of floats.
pub fn describe(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Null(data_type) => format!("NULL::{data_type}"),
        ScalarValue::Float64(v) => format!("{v:?}::Float64 [0x{:016x}]", v.to_bits()),
        ScalarValue::Float32(v) => format!("{v:?}::Float32 [0x{:08x}]", v.to_bits()),
        ScalarValue::Utf8(v) => format!("{v:?}::Utf8"),
        other => format!("{other}::{}", other.data_type()),
    }
}

/// Lossless text for an exact comparison: floats render with the shortest round-trip
/// digits, every `NaN` as `NaN`, and both zeros as `0` (SQL equality).
pub fn canonical_text(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Float64(v) if v.is_nan() => "NaN".to_owned(),
        ScalarValue::Float32(v) if v.is_nan() => "NaN".to_owned(),
        ScalarValue::Float64(v) if *v == 0.0 => "0".to_owned(),
        ScalarValue::Float32(v) if *v == 0.0 => "0".to_owned(),
        ScalarValue::Null(_) => "NULL".to_owned(),
        other => other.to_string(),
    }
}

fn render_rows(rows: &[Vec<ScalarValue>]) -> String {
    let mut out = String::new();
    for row in rows {
        let cells: Vec<_> = row.iter().map(describe).collect();
        let _ = writeln!(out, "  [{}]", cells.join(", "));
    }
    out
}

fn render_sides(expected: &[Vec<ScalarValue>], actual: &[Vec<ScalarValue>]) -> String {
    const MAX_ROWS: usize = 64;
    let head = |rows: &[Vec<ScalarValue>]| {
        let shown = &rows[..rows.len().min(MAX_ROWS)];
        let more = rows.len() - shown.len();
        let mut out = render_rows(shown);
        if more > 0 {
            let _ = writeln!(out, "  ... {more} more rows");
        }
        out
    };
    format!(
        "Expected ({} rows):\n{}Actual ({} rows):\n{}",
        expected.len(),
        head(expected),
        actual.len(),
        head(actual)
    )
}

/// Total order over exactly compared values: type first, then value. Floats order by SQL
/// value or by bit pattern, matching the equality the comparison applies.
fn exact_order(a: &ScalarValue, b: &ScalarValue, identity: FloatIdentity) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => return Ordering::Equal,
        (true, false) => return Ordering::Less,
        (false, true) => return Ordering::Greater,
        (false, false) => {}
    }
    a.data_type()
        .cmp(&b.data_type())
        .then_with(|| match (identity, a, b) {
            (FloatIdentity::Bits, ScalarValue::Float64(x), ScalarValue::Float64(y)) => {
                x.to_bits().cmp(&y.to_bits())
            }
            (FloatIdentity::Bits, ScalarValue::Float32(x), ScalarValue::Float32(y)) => {
                x.to_bits().cmp(&y.to_bits())
            }
            _ => a.cmp(b),
        })
}

fn compare_multisets(
    expected: &[Vec<ScalarValue>],
    actual: &[Vec<ScalarValue>],
    policy: &ResultPolicy,
) -> Result<(), TestUtilError> {
    let width = expected.first().map_or(0, Vec::len);
    let exact: Vec<usize> = (0..width)
        .filter(|&c| policy.comparison(c).is_exact())
        .collect();
    let key_order = |x: &[ScalarValue], y: &[ScalarValue]| {
        exact
            .iter()
            .map(|&c| exact_order(&x[c], &y[c], policy.identity))
            .find(|o| o.is_ne())
            .unwrap_or(Ordering::Equal)
    };
    let sorted = |rows: &[Vec<ScalarValue>]| {
        let mut indexes: Vec<usize> = (0..rows.len()).collect();
        indexes.sort_by(|&x, &y| key_order(&rows[x], &rows[y]));
        indexes
    };
    let (exp_order, act_order) = (sorted(expected), sorted(actual));
    let missing = |e: usize, a: Option<usize>| {
        let mut message = format!(
            "unordered rows differ: expected row {} not found in actual",
            render_rows(std::slice::from_ref(&expected[e])).trim()
        );
        if let Some(a) = a {
            let _ = write!(
                message,
                "; unmatched actual row {}",
                render_rows(std::slice::from_ref(&actual[a])).trim()
            );
        }
        TestUtilError::internal(format!("{message}\n{}", render_sides(expected, actual)))
    };
    let (mut i, mut j) = (0, 0);
    while i < exp_order.len() {
        let group_end = |order: &[usize], rows: &[Vec<ScalarValue>], start: usize| {
            let mut end = start + 1;
            while end < order.len() && key_order(&rows[order[start]], &rows[order[end]]).is_eq() {
                end += 1;
            }
            end
        };
        let i_end = group_end(&exp_order, expected, i);
        if j >= act_order.len() || key_order(&expected[exp_order[i]], &actual[act_order[j]]).is_ne()
        {
            return Err(missing(exp_order[i], act_order.get(j).copied()));
        }
        let j_end = group_end(&act_order, actual, j);
        let group_e = &exp_order[i..i_end];
        let group_a = &act_order[j..j_end];
        if let Some(unmatched) = match_group(group_e, group_a, expected, actual, policy) {
            return Err(missing(unmatched, group_a.first().copied()));
        }
        if group_e.len() != group_a.len() {
            return Err(TestUtilError::internal(format!(
                "unordered rows differ: {} expected and {} actual rows share {}\n{}",
                group_e.len(),
                group_a.len(),
                render_rows(std::slice::from_ref(&expected[group_e[0]])).trim(),
                render_sides(expected, actual)
            )));
        }
        (i, j) = (i_end, j_end);
    }
    Ok(())
}

/// Maximum bipartite matching between rows that share every exact column. Returns an
/// expected row left without a partner.
fn match_group(
    group_e: &[usize],
    group_a: &[usize],
    expected: &[Vec<ScalarValue>],
    actual: &[Vec<ScalarValue>],
    policy: &ResultPolicy,
) -> Option<usize> {
    unmatched_expected(group_e.len(), group_a.len(), |e, a| {
        compare_row(&expected[group_e[e]], &actual[group_a[a]], policy).is_ok()
    })
    .map(|e| group_e[e])
}

/// One-to-one matching of `expected` items onto `actual` items under `matches`, found with
/// augmenting paths so the outcome does not depend on input order. Returns the first
/// expected index left without a partner, or `None` when every expected item has one.
pub fn unmatched_expected(
    expected: usize,
    actual: usize,
    matches: impl Fn(usize, usize) -> bool,
) -> Option<usize> {
    let edges: Vec<Vec<usize>> = (0..expected)
        .map(|e| (0..actual).filter(|&a| matches(e, a)).collect())
        .collect();
    let mut partner: Vec<Option<usize>> = vec![None; actual];
    (0..expected).find(|&e| {
        let mut seen = vec![false; actual];
        !augment(e, &edges, &mut partner, &mut seen)
    })
}

fn augment(
    e: usize,
    edges: &[Vec<usize>],
    partner: &mut [Option<usize>],
    seen: &mut [bool],
) -> bool {
    for &a in &edges[e] {
        if seen[a] {
            continue;
        }
        seen[a] = true;
        if partner[a].is_none_or(|other| augment(other, edges, partner, seen)) {
            partner[a] = Some(e);
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use goose_types::Field;

    use super::*;

    const PARALLEL_SUM: &str = "four drivers add partial sums in arbitrary order";

    fn f(v: f64) -> ScalarValue {
        ScalarValue::Float64(v)
    }

    fn i(v: i64) -> ScalarValue {
        ScalarValue::Int64(v)
    }

    fn rows(values: &[&[ScalarValue]]) -> Vec<Vec<ScalarValue>> {
        values.iter().map(|row| row.to_vec()).collect()
    }

    fn ulp(max: u32) -> Comparison {
        Comparison::Ulp {
            max,
            justification: PARALLEL_SUM,
        }
    }

    #[test]
    fn exact_is_the_default_and_rejects_one_ulp() {
        let next = f64::from_bits(0.1f64.to_bits() + 1);
        let err = compare_rows(
            &rows(&[&[f(0.1)]]),
            &rows(&[&[f(next)]]),
            &ResultPolicy::ordered(),
        )
        .unwrap_err();
        for part in [
            "Exact",
            "0x3fb999999999999a",
            "0x3fb999999999999b",
            "ulp distance 1",
            "abs delta 1.3877787807814457e-17",
        ] {
            assert!(err.message.contains(part), "{part} missing from {err}");
        }
    }

    #[test]
    fn sql_identity_equates_nans_and_signed_zeros_but_bits_do_not() {
        let quiet = f64::NAN;
        let payload = f64::from_bits(quiet.to_bits() | 1);
        let sql = ResultPolicy::ordered();
        assert!(compare_rows(&rows(&[&[f(quiet)]]), &rows(&[&[f(payload)]]), &sql).is_ok());
        assert!(compare_rows(&rows(&[&[f(0.0)]]), &rows(&[&[f(-0.0)]]), &sql).is_ok());
        let bits = ResultPolicy::ordered().bitwise();
        assert!(compare_rows(&rows(&[&[f(quiet)]]), &rows(&[&[f(payload)]]), &bits).is_err());
        assert!(compare_rows(&rows(&[&[f(0.0)]]), &rows(&[&[f(-0.0)]]), &bits).is_err());
    }

    #[test]
    fn bounds_never_admit_nan_infinity_or_sign_changes() {
        let policy = ResultPolicy::ordered().with_column(0, ulp(u32::MAX));
        for (e, a) in [
            (f64::NAN, 1.0),
            (1.0, f64::NAN),
            (f64::INFINITY, f64::MAX),
            (f64::INFINITY, f64::NEG_INFINITY),
        ] {
            assert!(
                compare_rows(&rows(&[&[f(e)]]), &rows(&[&[f(a)]]), &policy).is_err(),
                "{e} vs {a}"
            );
        }
        let relative = ResultPolicy::ordered().with_column(
            0,
            Comparison::Relative {
                max: 1e-6,
                justification: PARALLEL_SUM,
            },
        );
        // No absolute floor: a zero expectation admits only zero.
        assert!(compare_rows(&rows(&[&[f(0.0)]]), &rows(&[&[f(1e-300)]]), &relative).is_err());
        assert!(compare_rows(&rows(&[&[f(1.0)]]), &rows(&[&[f(1.0 + 1e-7)]]), &relative).is_ok());
    }

    #[test]
    fn ulp_bounds_are_inclusive_and_symmetric_across_zero() {
        assert_eq!(ulp_distance_f64(-0.0, 0.0), Some(0));
        assert_eq!(
            ulp_distance_f64(-f64::from_bits(1), f64::from_bits(1)),
            Some(2)
        );
        assert_eq!(
            ulp_distance_f32(1.0, f32::from_bits(1.0f32.to_bits() + 3)),
            Some(3)
        );
        let two = f64::from_bits(1.0f64.to_bits() + 2);
        let three = f64::from_bits(1.0f64.to_bits() + 3);
        let policy = ResultPolicy::ordered().with_column(0, ulp(2));
        assert!(compare_rows(&rows(&[&[f(1.0)]]), &rows(&[&[f(two)]]), &policy).is_ok());
        assert!(compare_rows(&rows(&[&[f(1.0)]]), &rows(&[&[f(three)]]), &policy).is_err());
    }

    #[test]
    fn bounded_policies_reject_exact_types_and_malformed_bounds() {
        let policy = ResultPolicy::ordered().with_column(0, ulp(4));
        let err = compare_rows(&rows(&[&[i(1)]]), &rows(&[&[i(1)]]), &policy).unwrap_err();
        assert!(err.message.contains("floating-point"), "{err}");
        let decimal = ScalarValue::Decimal128(15, 4, 1);
        let err =
            compare_rows(&[vec![decimal.clone()]], &rows(&[&[decimal]]), &policy).unwrap_err();
        assert!(err.message.contains("floating-point"), "{err}");
        for bad in [
            Comparison::Ulp {
                max: 1,
                justification: " ",
            },
            Comparison::Ulp {
                max: 0,
                justification: PARALLEL_SUM,
            },
            Comparison::Relative {
                max: -1e-9,
                justification: PARALLEL_SUM,
            },
            Comparison::Relative {
                max: f64::INFINITY,
                justification: PARALLEL_SUM,
            },
            Comparison::Relative {
                max: f64::NAN,
                justification: PARALLEL_SUM,
            },
            Comparison::Relative {
                max: 1.0,
                justification: PARALLEL_SUM,
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?}");
            let policy = ResultPolicy::ordered().with_column(0, bad);
            assert!(compare_rows(&rows(&[&[f(1.0)]]), &rows(&[&[f(1.0)]]), &policy).is_err());
        }
        let bits = ResultPolicy::ordered().bitwise().with_column(0, ulp(1));
        assert!(compare_rows(&rows(&[&[f(1.0)]]), &rows(&[&[f(1.0)]]), &bits).is_err());
        let out_of_range = ResultPolicy::ordered().with_column(3, ulp(1));
        assert!(compare_rows(&rows(&[&[f(1.0)]]), &rows(&[&[f(1.0)]]), &out_of_range).is_err());
    }

    #[test]
    fn integers_and_decimals_compare_by_type_and_exact_value() {
        let policy = ResultPolicy::ordered();
        let big = i64::MAX;
        // Adjacent integers that collapse to the same float stay distinct.
        assert!(compare_rows(&rows(&[&[i(big)]]), &rows(&[&[i(big - 1)]]), &policy).is_err());
        assert!(
            compare_rows(
                &rows(&[&[ScalarValue::Int32(1)]]),
                &rows(&[&[i(1)]]),
                &policy
            )
            .is_err()
        );
        let d = |v, p, s| ScalarValue::Decimal128(v, p, s);
        assert!(compare_rows(&rows(&[&[d(15, 4, 1)]]), &rows(&[&[d(15, 4, 1)]]), &policy).is_ok());
        assert!(
            compare_rows(&rows(&[&[d(15, 4, 1)]]), &rows(&[&[d(150, 5, 2)]]), &policy).is_err()
        );
        assert!(compare_rows(&rows(&[&[d(15, 4, 1)]]), &rows(&[&[d(15, 5, 1)]]), &policy).is_err());
        assert!(compare_rows(&rows(&[&[f(1.5)]]), &rows(&[&[d(15, 4, 1)]]), &policy).is_err());
        let null = ScalarValue::Null(DataType::Int64);
        assert!(compare_rows(&[vec![null.clone()]], &rows(&[&[i(0)]]), &policy).is_err());
        assert!(compare_rows(&[vec![null.clone()]], &rows(&[&[null]]), &policy).is_ok());
    }

    #[test]
    fn row_and_column_counts_are_checked_independently() {
        let policy = ResultPolicy::unordered();
        let err = compare_rows(&rows(&[&[i(1)]]), &rows(&[]), &policy).unwrap_err();
        assert!(err.message.contains("row count mismatch"), "{err}");
        let err = compare_rows(&rows(&[&[i(1)]]), &rows(&[&[i(1), i(2)]]), &policy).unwrap_err();
        assert!(err.message.contains("column count mismatch"), "{err}");
    }

    #[test]
    fn unordered_results_keep_duplicate_multiplicity() {
        let policy = ResultPolicy::unordered();
        let expected = rows(&[&[i(1)], &[i(1)], &[i(2)]]);
        assert!(compare_rows(&expected, &rows(&[&[i(2)], &[i(1)], &[i(1)]]), &policy).is_ok());
        assert!(compare_rows(&expected, &rows(&[&[i(1)], &[i(2)], &[i(2)]]), &policy).is_err());
        let ordered = ResultPolicy::ordered();
        assert!(compare_rows(&expected, &rows(&[&[i(2)], &[i(1)], &[i(1)]]), &ordered).is_err());
    }

    #[test]
    fn bounded_unordered_matching_is_one_to_one_and_does_not_sort_approximately() {
        let one = 1.0f64;
        let up = f64::from_bits(one.to_bits() + 1);
        let up2 = f64::from_bits(one.to_bits() + 2);
        let policy = ResultPolicy::unordered().with_column(1, ulp(1));
        // A greedy first-fit match would pair expected `1` with actual `up` and strand `up2`.
        let expected = rows(&[&[i(7), f(one)], &[i(7), f(up2)]]);
        let actual = rows(&[&[i(7), f(up)], &[i(7), f(one)]]);
        assert!(compare_rows(&expected, &actual, &policy).is_ok());
        // Two expected rows cannot share one actual row.
        let doubled = rows(&[&[i(7), f(one)], &[i(7), f(one)]]);
        let spread = rows(&[&[i(7), f(up)], &[i(7), f(up2 + 1.0)]]);
        assert!(compare_rows(&doubled, &spread, &policy).is_err());
        // Exact key columns still separate groups.
        let shifted = rows(&[&[i(7), f(one)], &[i(8), f(up2)]]);
        assert!(compare_rows(&expected, &shifted, &policy).is_err());
    }

    #[test]
    fn batches_compare_schema_names_types_and_nullability() {
        let schema = |name: &str, data_type: DataType, nullable| {
            Arc::new(Schema::new(vec![Field::new(name, data_type, nullable)]))
        };
        let batch = |schema: Arc<Schema>, value: ScalarValue| {
            let column =
                goose_vector::Vector::from_scalars(&schema.fields[0].data_type, &[value]).unwrap();
            RowVector::new(schema, vec![Arc::new(column)]).unwrap()
        };
        let policy = ResultPolicy::ordered();
        let base = batch(schema("x", DataType::Int64, false), i(1));
        assert!(
            compare_batches(
                std::slice::from_ref(&base),
                std::slice::from_ref(&base),
                &policy
            )
            .is_ok()
        );
        for other in [
            batch(schema("y", DataType::Int64, false), i(1)),
            batch(schema("x", DataType::Int64, true), i(1)),
            batch(schema("x", DataType::Int32, false), ScalarValue::Int32(1)),
        ] {
            let err = compare_batches(std::slice::from_ref(&base), &[other], &policy).unwrap_err();
            assert!(err.message.contains("schema mismatch"), "{err}");
        }
        let float = batch(schema("x", DataType::Float64, false), f(1.0));
        let int_policy = ResultPolicy::ordered().with_column(0, ulp(1));
        assert!(
            compare_batches(
                std::slice::from_ref(&float),
                std::slice::from_ref(&float),
                &int_policy
            )
            .is_ok()
        );
        assert!(
            compare_batches(
                std::slice::from_ref(&base),
                std::slice::from_ref(&base),
                &int_policy
            )
            .is_err()
        );
    }

    #[test]
    fn canonical_text_is_lossless_for_floats() {
        let tiny = 0.1 + 0.2;
        assert_eq!(canonical_text(&f(tiny)), "0.30000000000000004");
        assert_eq!(canonical_text(&f(-0.0)), "0");
        assert_eq!(canonical_text(&f(f64::NAN)), "NaN");
        assert_eq!(canonical_text(&f(f64::NEG_INFINITY)), "-inf");
        assert_eq!(canonical_text(&ScalarValue::Float32(0.1)), "0.1");
        assert_eq!(
            canonical_text(&ScalarValue::Decimal128(1500, 6, 3)),
            "1.500"
        );
        assert_eq!(
            tiny.to_string().parse::<f64>().unwrap().to_bits(),
            tiny.to_bits()
        );
    }
}
