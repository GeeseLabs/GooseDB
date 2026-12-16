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

//! Bounded regular expressions with selection-aware lazy compilation.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::ConcreteFlatVector;
use goose_vector::ConcreteFlatVectorBuilder;
#[cfg(test)]
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::Int64Type;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Utf8Type;
use goose_vector::Vector;
use goose_vector::concrete::BooleanBuilder;
use goose_vector::eval_memory::EvalScratchGuard;
use regex::CaptureLocations;
use regex::Regex;
use regex::RegexBuilder;

use crate::error::FunctionError;
use crate::string::CompiledLikeMatcher;
use crate::string::LiteralPattern;
use crate::string::push_bounded_guarded;

const MAX_PATTERN_BYTES: usize = 4096;
const MAX_FLAG_BYTES: usize = 16;
const MAX_PROGRAM_BYTES: usize = 2 * 1024 * 1024;

// The body must be a literal in the default regex syntax. SQL wildcard
// characters remain literal here. Anything ambiguous goes through RegexBuilder.
pub(crate) fn literal_regex<'a>(pattern: &'a str, flags: &str) -> Option<LiteralPattern<'a>> {
    if pattern.len() > MAX_PATTERN_BYTES || !matches!(flags, "" | "c") {
        return None;
    }
    let start = pattern.starts_with('^');
    let end = pattern.ends_with('$');
    let body = pattern.strip_prefix('^').unwrap_or(pattern);
    let body = body.strip_suffix('$').unwrap_or(body);
    if body.bytes().any(|b| br"\.^$|?*+()[]{}".contains(&b)) {
        return None;
    }
    Some(match (start, end) {
        (true, true) => LiteralPattern::Exact(body),
        (true, false) => LiteralPattern::Prefix(body),
        (false, true) => LiteralPattern::Suffix(body),
        (false, false) => LiteralPattern::Contains(body),
    })
}

struct Program {
    regex: Arc<Regex>,
    global: bool,
    locations: Option<CaptureLocations>,
    _charge: goose_vector::eval_memory::EvalScratchGuard,
}

impl Program {
    fn compile(pattern: &str, flags: &str, replacement: bool) -> exn::Result<Self, FunctionError> {
        Self::build(pattern, flags, replacement, false)
    }

    fn validate(
        pattern: &str,
        flags: &str,
        replacement: bool,
    ) -> exn::Result<(bool, bool), FunctionError> {
        if pattern.len() > MAX_PATTERN_BYTES || flags.len() > MAX_FLAG_BYTES {
            exn::bail!(FunctionError::invalid_sql(
                "Regex pattern or flags exceed size limit"
            ));
        }
        let mut insensitive = false;
        let mut global = false;
        for flag in flags.chars() {
            match flag {
                'i' => insensitive = true,
                'c' => insensitive = false,
                'g' if replacement => global = true,
                _ => exn::bail!(FunctionError::invalid_sql("Unsupported regex flag")),
            }
        }
        Ok((insensitive, global))
    }

    fn build(
        pattern: &str,
        flags: &str,
        replacement: bool,
        metered: bool,
    ) -> exn::Result<Self, FunctionError> {
        let (insensitive, global) = Self::validate(pattern, flags, replacement)?;
        let mut charge = EvalScratchGuard::default();
        if metered {
            charge
                .try_reserve_total(CompiledRegexMatcher::PROGRAM_BUDGET)
                .map_err(FunctionError::from_vector)?;
        }
        let regex = RegexBuilder::new(pattern)
            .case_insensitive(insensitive)
            .nest_limit(64)
            .size_limit(MAX_PROGRAM_BYTES)
            .dfa_size_limit(MAX_PROGRAM_BYTES)
            .build()
            .map_err(|e| FunctionError::invalid_sql(format!("Invalid regular expression: {e}")))?;
        Ok(Self {
            regex: Arc::new(regex),
            global,
            locations: None,
            _charge: charge,
        })
    }

    fn dynamic(pattern: &str, flags: &str, replacement: bool) -> exn::Result<Self, FunctionError> {
        Self::build(pattern, flags, replacement, true)
    }

    fn get<'a>(
        slot: &'a mut Option<Self>,
        pattern: &str,
        flags: &str,
        replacement: bool,
    ) -> exn::Result<&'a mut Self, FunctionError> {
        Ok(match slot {
            Some(program) => program,
            None => slot.insert(Self::dynamic(pattern, flags, replacement)?),
        })
    }

    fn capture_ranges_at<'a>(
        &mut self,
        text: &'a str,
        start: usize,
    ) -> Option<(regex::Match<'a>, &CaptureLocations)> {
        let locs = self
            .locations
            .get_or_insert_with(|| self.regex.capture_locations());
        self.regex
            .captures_read_at(locs, text, start)
            .map(|m| (m, &*locs))
    }

    fn replace_into(
        &mut self,
        text: &str,
        replacement: &str,
        literal: bool,
        out: &mut String,
        guard: &mut EvalScratchGuard,
    ) -> exn::Result<(), FunctionError> {
        if goose_vector::eval_memory::is_active() {
            // Recoverable overflow must precede scratch admission, including
            // expansion of capture references and zero-length matches.
            let mut bytes = 0usize;
            self.visit_replacement(text, replacement, literal, |piece| {
                bytes = bytes.saturating_add(piece.len());
                if bytes > goose_vector::MAX_STRING_BYTES {
                    exn::bail!(crate::string::string_overflow());
                }
                Ok(())
            })?;
        }
        out.clear();
        self.visit_replacement(text, replacement, literal, |piece| {
            push_bounded_guarded(out, piece, guard)
        })
    }

    fn visit_replacement(
        &mut self,
        text: &str,
        replacement: &str,
        literal: bool,
        mut emit: impl FnMut(&str) -> exn::Result<(), FunctionError>,
    ) -> exn::Result<(), FunctionError> {
        let mut copied = 0;
        if literal {
            // Finding match boundaries needs no capture slots or expansion.
            for matched in self.regex.find_iter(text) {
                emit(&text[copied..matched.start()])?;
                emit(replacement)?;
                copied = matched.end();
                if !self.global {
                    break;
                }
            }
        } else {
            let mut start = 0;
            let mut last_end = None;
            while let Some((matched, ranges)) = self.capture_ranges_at(text, start) {
                // As in captures_iter, skip empty matches that touch the previous
                // match. Keep the full haystack for anchors and word boundaries.
                if matched.is_empty() && last_end == Some(matched.end()) {
                    let Some(ch) = text[start..].chars().next() else {
                        break;
                    };
                    start += ch.len_utf8();
                    continue;
                }
                emit(&text[copied..matched.start()])?;
                append_replacement(&mut emit, replacement, |i| {
                    ranges.get(i).map(|(a, b)| &text[a..b])
                })?;
                copied = matched.end();
                if !self.global {
                    break;
                }
                last_end = Some(copied);
                start = copied;
            }
        }
        emit(&text[copied..])
    }
}

fn append_replacement<'a>(
    emit: &mut impl FnMut(&str) -> exn::Result<(), FunctionError>,
    mut replacement: &str,
    group: impl Fn(usize) -> Option<&'a str>,
) -> exn::Result<(), FunctionError> {
    while let Some(i) = replacement.find(['$', '\\']) {
        emit(&replacement[..i])?;
        replacement = &replacement[i..];
        let introducer = replacement.as_bytes()[0];
        match replacement.as_bytes().get(1) {
            Some(d @ b'0'..=b'9') => {
                if let Some(value) = group(usize::from(*d - b'0')) {
                    emit(value)?;
                }
                replacement = &replacement[2..];
            }
            Some(&escaped) if escaped == introducer => {
                emit(&replacement[..1])?;
                replacement = &replacement[2..];
            }
            _ => {
                emit(&replacement[..1])?;
                replacement = &replacement[1..];
            }
        }
    }
    emit(replacement)
}

enum TextOp<'a> {
    Extract(usize),
    Replace { value: &'a str, literal: bool },
}

impl<'a> TextOp<'a> {
    fn replace(value: &'a str) -> Self {
        Self::Replace {
            value,
            literal: !value.contains(['$', '\\']),
        }
    }

    fn from_arg(func: ScalarFunc, arg: Option<&'a ScalarValue>) -> Option<Self> {
        match (func, arg) {
            (ScalarFunc::RegexpExtract, Some(ScalarValue::Int64(n))) => {
                Some(Self::Extract(usize::try_from(*n).unwrap_or(usize::MAX)))
            }
            (ScalarFunc::RegexpExtract, _) => Some(Self::Extract(0)),
            (ScalarFunc::RegexpReplace, Some(ScalarValue::Utf8(repl))) => Some(Self::replace(repl)),
            _ => None,
        }
    }

    fn apply<'s>(
        &self,
        program: &mut Program,
        text: &'s str,
        scratch: &'s mut String,
        guard: &mut EvalScratchGuard,
    ) -> exn::Result<&'s str, FunctionError> {
        Ok(match *self {
            Self::Extract(0) => program.regex.find(text).map_or("", |m| m.as_str()),
            Self::Extract(group) => program
                .capture_ranges_at(text, 0)
                .and_then(|(_, locations)| locations.get(group))
                .map_or("", |(a, b)| &text[a..b]),
            Self::Replace { value, literal } => {
                program.replace_into(text, value, literal, scratch, guard)?;
                scratch
            }
        })
    }

    fn eval(
        &self,
        input: &Vector,
        active: Option<&SelectivityVector>,
        pattern: &str,
        flags: &str,
        mut compiled: Option<Program>,
    ) -> exn::Result<Vector, FunctionError> {
        let active = active.and_then(SelectivityVector::bitmap);
        if let Vector::Constant(c) = input
            && let ScalarValue::Utf8(text) = c.value()
        {
            let program = Program::get(
                &mut compiled,
                pattern,
                flags,
                matches!(self, Self::Replace { .. }),
            )?;
            let mut guard = EvalScratchGuard::default();
            let mut scratch = String::new();
            let result = self.apply(program, text, &mut scratch, &mut guard)?;
            let value = if matches!(self, Self::Replace { .. }) {
                guard.transfer_to_scope();
                scratch
            } else {
                goose_vector::eval_memory::try_reserve_eval_bytes(result.len())
                    .map_err(FunctionError::from_vector)?;
                result.to_owned()
            };
            return Vector::new_constant(ScalarValue::Utf8(value), input.len())
                .with_active_rows(active)
                .map_err(FunctionError::from_vector);
        }
        if let Vector::Dictionary(d) = input
            && d.values.len() < input.len()
        {
            // Inactive and unreferenced codes must not trigger replacement overflow.
            let (valid, used) = d.active_codes(active);
            let values_vec = d.values.to_vector();
            let values = self.eval_rows(&values_vec, Some(&used), pattern, flags, compiled)?;
            return Vector::from_dictionary(d.indices.clone(), values, valid)
                .map_err(FunctionError::from_vector);
        }
        self.eval_rows(input, active, pattern, flags, compiled)
    }

    fn eval_rows(
        &self,
        source: &Vector,
        mask: Option<&Bitmap>,
        pattern: &str,
        flags: &str,
        mut compiled: Option<Program>,
    ) -> exn::Result<Vector, FunctionError> {
        let mut output = StringViewBuilder::try_with_capacity(source.len())
            .map_err(FunctionError::from_vector)?;
        let mut scratch = String::new();
        let mut guard = EvalScratchGuard::default();
        let mut append = |value: Option<&str>| -> exn::Result<(), FunctionError> {
            let Some(value) = value else {
                output.append_null();
                return Ok(());
            };
            let program = Program::get(
                &mut compiled,
                pattern,
                flags,
                matches!(self, Self::Replace { .. }),
            )?;
            output
                .try_append_str(self.apply(program, value, &mut scratch, &mut guard)?)
                .map_err(FunctionError::from_vector)
        };
        if let Vector::Flat(FlatVector::Utf8 {
            views,
            buffers,
            nulls: None,
        }) = source
            && mask.is_none()
        {
            for view in views.iter() {
                append(Some(view.as_str(buffers)))?;
            }
        } else {
            let text = source
                .downcast::<Utf8Type>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected regex input text"))?;
            for row in 0..source.len() {
                append(
                    mask.is_none_or(|m| m.is_set(row))
                        .then(|| text.get(row))
                        .flatten(),
                )?;
            }
        }
        Ok(Vector::Flat(output.finish()))
    }
}

// Keep the input slices and compiled expressions only for this batch. A small
// ring bounds the number of programs even for a column of distinct patterns.
#[derive(Default)]
struct Programs<'a> {
    replacement: bool,
    entries: Vec<(&'a str, &'a str, Program)>,
}

impl<'a> Programs<'a> {
    fn get(
        &mut self,
        pattern: &'a str,
        flags: &'a str,
    ) -> exn::Result<&mut Program, FunctionError> {
        // At most 8 MiB of compiled programs at the per-pattern size limit.
        const CAPACITY: usize = (8 * 1024 * 1024) / MAX_PROGRAM_BYTES;
        if let Some(i) = self
            .entries
            .iter()
            .position(|&(p, f, _)| p == pattern && f == flags)
        {
            return Ok(&mut self.entries[i].2);
        }
        // The oldest entry gives up its lease before an admission retry.
        if self.entries.len() == CAPACITY {
            self.entries.remove(0);
        }
        let program = loop {
            match Program::dynamic(pattern, flags, self.replacement) {
                Err(err)
                    if err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                        && !self.entries.is_empty() =>
                {
                    self.entries.remove(0);
                }
                other => break other?,
            }
        };
        self.entries.push((pattern, flags, program));
        Ok(&mut self.entries.last_mut().expect("inserted regex").2)
    }
}

/// Immutable pattern and options. Capture locations and output scratch belong to each evaluation.
#[derive(Debug, Clone)]
pub struct CompiledRegexMatcher {
    pattern: RegexPattern,
    func: ScalarFunc,
    extra: Option<ScalarValue>,
}

#[derive(Debug, Clone)]
enum RegexPattern {
    Literal(CompiledLikeMatcher),
    Regex(Arc<Regex>, bool),
}

impl CompiledRegexMatcher {
    // The regex crate exposes limits on the compiled automaton and lazy DFA
    // cache, but no retained-size accessor.
    pub const PROGRAM_BUDGET: usize = 2 * MAX_PROGRAM_BYTES;

    pub fn compile_budget(func: ScalarFunc, pattern: &str, flags: &str) -> usize {
        if Program::validate(pattern, flags, func == ScalarFunc::RegexpReplace).is_err() {
            // Leave invalid literals to lazy evaluation (including TRY).
            return 0;
        }
        if func == ScalarFunc::RegexpMatches && literal_regex(pattern, flags).is_some() {
            pattern.len()
        } else {
            Self::PROGRAM_BUDGET
        }
    }

    pub fn approx_memory_bytes(&self) -> usize {
        let pattern = match &self.pattern {
            RegexPattern::Literal(m) => m.approx_memory_bytes(),
            RegexPattern::Regex(r, _) => Self::PROGRAM_BUDGET + r.as_str().len(),
        };
        pattern
            + match &self.extra {
                Some(ScalarValue::Utf8(s)) => s.capacity(),
                _ => 0,
            }
    }

    pub fn try_new(
        func: ScalarFunc,
        pattern: &str,
        flags: &str,
        extra: Option<&ScalarValue>,
    ) -> Option<Self> {
        match (func, extra) {
            (ScalarFunc::RegexpMatches, None)
            | (ScalarFunc::RegexpExtract, None | Some(ScalarValue::Int64(_)))
            | (ScalarFunc::RegexpReplace, Some(ScalarValue::Utf8(_))) => {}
            _ => return None,
        }
        let pattern = if func == ScalarFunc::RegexpMatches
            && let Some(literal) = literal_regex(pattern, flags)
        {
            RegexPattern::Literal(CompiledLikeMatcher::literal(pattern, literal))
        } else {
            let program =
                Program::compile(pattern, flags, func == ScalarFunc::RegexpReplace).ok()?;
            RegexPattern::Regex(program.regex, program.global)
        };
        Some(Self {
            pattern,
            func,
            extra: extra.cloned(),
        })
    }

    pub fn eval(
        &self,
        input: &Vector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vector, FunctionError> {
        let len = input.len();
        if let Some(sel) = active
            && sel.len() != len
        {
            exn::bail!(FunctionError::invalid_sql(format!(
                "Active selection length {} does not match vector length {len}",
                sel.len()
            )));
        }
        if len == 0
            || active.is_some_and(SelectivityVector::is_empty_selection)
            || input.data_type() == DataType::Null
            || matches!(input, Vector::Constant(c) if c.value().is_null())
        {
            let ty = if self.func == ScalarFunc::RegexpMatches {
                DataType::Boolean
            } else {
                DataType::Utf8
            };
            return Ok(Vector::new_null(ty, len));
        }
        let (regex, global) = match &self.pattern {
            RegexPattern::Literal(literal) => return literal.eval(input, active),
            RegexPattern::Regex(regex, global) => (regex, *global),
        };
        if let Some(op) = TextOp::from_arg(self.func, self.extra.as_ref()) {
            let program = Program {
                regex: regex.clone(),
                global,
                locations: None,
                _charge: Default::default(),
            };
            return op.eval(input, active, "", "", Some(program));
        }
        let mask = active.and_then(SelectivityVector::bitmap);
        if let Vector::Constant(c) = input
            && let ScalarValue::Utf8(text) = c.value()
        {
            return Vector::new_constant(ScalarValue::Boolean(regex.is_match(text)), len)
                .with_active_rows(mask)
                .map_err(FunctionError::from_vector);
        }
        if let Vector::Dictionary(d) = input
            && d.values.len() < len
        {
            let (nulls, used) = d.active_codes(mask);
            let values_vec = d.values.to_vector();
            let values = self.eval(&values_vec, Some(&SelectivityVector::from_bitmap(used)))?;
            return Vector::from_dictionary(d.indices.clone(), values, nulls)
                .map_err(FunctionError::from_vector);
        }
        let text = input
            .downcast::<Utf8Type>()
            .ok_or_else(|| FunctionError::type_mismatch("Expected regex input text"))?;
        crate::string::match_text(&text, active, |s| Ok(regex.is_match(s)))
    }
}

pub(crate) fn eval_regex(
    func: ScalarFunc,
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let flags_idx = if func == ScalarFunc::RegexpMatches {
        2
    } else {
        3
    };
    let literal = |i: usize| match args.get(i) {
        Some(Vector::Constant(c)) => Some(c.value()),
        _ => None,
    };
    if len == 0
        || active.is_some_and(SelectivityVector::is_empty_selection)
        || args.iter().any(|v| {
            matches!(v, Vector::Constant(c) if c.value().is_null())
                || v.data_type() == DataType::Null
        })
    {
        return Ok(Vector::new_null(out_type.clone(), len));
    }
    let flags = match literal(flags_idx) {
        Some(ScalarValue::Utf8(s)) => Some(s.as_str()),
        None if args.len() <= flags_idx => Some(""),
        _ => None,
    };
    if let (Some(ScalarValue::Utf8(pattern)), Some(flags)) = (literal(1), flags) {
        if func == ScalarFunc::RegexpMatches
            && let Some(text) = args[0].downcast::<Utf8Type>()
        {
            if let Some(literal) = literal_regex(pattern, flags) {
                return literal.eval(&text, active);
            }
            let mut compiled = None;
            return crate::string::match_text(&text, active, |s| {
                let p = Program::get(&mut compiled, pattern, flags, false)?;
                Ok(p.regex.is_match(s))
            });
        }
        if args[0].data_type() == DataType::Utf8
            && (args.len() == 2 || literal(2).is_some())
            && let Some(op) = TextOp::from_arg(func, literal(2))
        {
            return op.eval(args[0], active, pattern, flags, None);
        }
    }
    let strings = |v: &Vector| {
        v.downcast::<Utf8Type>()
            .ok_or_else(|| FunctionError::type_mismatch("Expected strings for regex matching"))
    };
    let text = strings(args[0])?;
    let patterns = strings(args[1])?;
    let flags = args.get(flags_idx).copied().map(strings).transpose()?;
    let operands = |row| {
        if active.is_some_and(|a| !a.is_selected(row)) {
            return None;
        }
        let flags = match &flags {
            Some(values) => values.get(row)?,
            None => "",
        };
        Some((text.get(row)?, patterns.get(row)?, flags))
    };
    let mut programs = Programs {
        replacement: func == ScalarFunc::RegexpReplace,
        ..Programs::default()
    };
    if func == ScalarFunc::RegexpMatches {
        let mut out = BooleanBuilder::with_capacity(len);
        for row in 0..len {
            let Some((value, pattern, flags)) = operands(row) else {
                out.append_null();
                continue;
            };
            out.append(match literal_regex(pattern, flags) {
                Some(literal) => literal.matches(value),
                None => programs.get(pattern, flags)?.regex.is_match(value),
            });
        }
        return Ok(Vector::Flat(out.finish().upcast()));
    }

    let replacements = if func == ScalarFunc::RegexpReplace {
        Some(strings(args[2])?)
    } else {
        None
    };
    let groups = if func == ScalarFunc::RegexpExtract && args.len() >= 3 {
        Some(
            args[2]
                .downcast::<Int64Type>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected integer capture group"))?,
        )
    } else {
        None
    };
    let operation = |row| {
        Some(match (&replacements, &groups) {
            (Some(values), _) => TextOp::replace(values.get(row)?),
            (_, Some(values)) => {
                TextOp::Extract(usize::try_from(values.get(row)?.0).unwrap_or(usize::MAX))
            }
            _ => TextOp::Extract(0),
        })
    };
    let mut out = StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut scratch = String::new();
    let mut guard = EvalScratchGuard::default();
    for row in 0..len {
        let Some((value, pattern, flags)) = operands(row) else {
            out.append_null();
            continue;
        };
        let Some(op) = operation(row) else {
            out.append_null();
            continue;
        };
        loop {
            let program = programs.get(pattern, flags)?;
            let result = op
                .apply(program, value, &mut scratch, &mut guard)
                .and_then(|text| out.try_append_str(text).map_err(FunctionError::from_vector));
            match result {
                Err(err)
                    if err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                        && programs.entries.len() > 1 =>
                {
                    // Failed admission hasn't appended a view. Keep the active
                    // program and retry this row after dropping idle leases.
                    programs
                        .entries
                        .retain(|&(p, f, _)| p == pattern && f == flags);
                }
                other => break other?,
            }
        }
    }
    Ok(Vector::Flat(out.finish()))
}

#[cfg(test)]
mod tests {
    use goose_vector::AlignedBuffer;

    use super::*;

    #[test]
    fn literal_shortcuts_agree_with_regex_syntax_and_anchors() {
        for pattern in [
            "", "^", "$", "^$", "%", "^a_b", "雪$", "^a_%$", "x\ny", "a-b", "🦀",
        ] {
            let literal = literal_regex(pattern, "").unwrap();
            let regex = Program::compile(pattern, "", false).unwrap();
            for text in [
                "", "a_b", "a_%", "a_%\n", "a-ab", "x\ny", "🦀雪", "雪\n", "a-b",
            ] {
                assert_eq!(
                    literal.matches(text),
                    regex.regex.is_match(text),
                    "{pattern:?} {text:?}"
                );
            }
        }
        for pattern in [
            r"\.", "a.b", "a|b", "^^b", "b$$", "[", "(?i)a", "a{2}", "a+", "a?", ".*",
        ] {
            assert!(literal_regex(pattern, "").is_none());
        }
        assert!(literal_regex(&"x".repeat(MAX_PATTERN_BYTES + 1), "").is_none());
        for flag in ["i", "g", "z"] {
            assert!(literal_regex("abc", flag).is_none());
        }
    }

    #[test]
    fn global_capture_replacement_agrees_with_capture_iteration() {
        let mut out = String::new();
        for pattern in [
            "", "(a*)", "(a|)", "(a)?(b)", r"(\b)", "(?m)^", "$", "(雪|.)", "(.*?)",
        ] {
            let mut program = Program::compile(pattern, "g", true).unwrap();
            for text in ["", "a", "aaab", "bba", "雪a🦀", "é\n雪\n", "a b", "🦀🦀"] {
                let mut expected = String::new();
                let mut copied = 0;
                for captures in program.regex.captures_iter(text) {
                    let matched = captures.get(0).unwrap();
                    expected.push_str(&text[copied..matched.start()]);
                    append_replacement(
                        &mut |piece| {
                            expected.push_str(piece);
                            Ok(())
                        },
                        r"<$0:$1:\2>",
                        |i| captures.get(i).map(|m| m.as_str()),
                    )
                    .unwrap();
                    copied = matched.end();
                }
                expected.push_str(&text[copied..]);
                program
                    .replace_into(
                        text,
                        r"<$0:$1:\2>",
                        false,
                        &mut out,
                        &mut EvalScratchGuard::default(),
                    )
                    .unwrap();
                assert_eq!(out, expected, "{pattern:?} {text:?}");
            }
        }
    }

    #[test]
    fn bounded_cache_compiles_alternating_patterns_only_twice() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        use goose_vector::eval_memory::EvalMemoryScope;
        use goose_vector::eval_memory::EvalMemoryTracker;
        #[derive(Default)]
        struct Counts(AtomicUsize, AtomicUsize);
        impl EvalMemoryTracker for Counts {
            fn try_reserve(&self, bytes: usize) -> exn::Result<(), goose_vector::VectorError> {
                self.0.fetch_add(1, Ordering::Relaxed);
                self.1.fetch_add(bytes, Ordering::Relaxed);
                Ok(())
            }
            fn release(&self, bytes: usize) {
                self.1.fetch_sub(bytes, Ordering::Relaxed);
            }
        }
        let counts = Arc::new(Counts::default());
        let _scope = EvalMemoryScope::enter(counts.clone());
        let mut cache = Programs::default();
        for i in 0..4096 {
            cache.get(["[a-z]+", "[0-9]+"][i % 2], "").unwrap();
        }
        assert_eq!(counts.0.load(Ordering::Relaxed), 2);
        drop(cache);
        assert_eq!(counts.1.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn dynamic_programs_reuse_capture_storage_and_evict_with_flags() {
        let mut programs = Programs::default();
        let insensitive = programs.get("(a)", "i").unwrap();
        assert!(insensitive.capture_ranges_at("A", 0).is_some());
        assert!(!programs.get("(a)", "c").unwrap().regex.is_match("A"));
        assert!(programs.get("(a)", "i").unwrap().locations.is_some());
        for pattern in ["a+", "b+", "c+", "d+", "e+"] {
            programs.get(pattern, "").unwrap();
        }
        assert_eq!(programs.entries.len(), 4);
        assert!(programs.get("(a)", "i").unwrap().locations.is_none());
    }

    #[test]
    fn fixed_regex_respects_dictionary_and_selection_nulls() {
        let string = |s: &str| ScalarValue::Utf8(s.to_owned());
        let values = Vector::from_scalars(
            &DataType::Utf8,
            &[
                string("中17"),
                ScalarValue::Null(DataType::Utf8),
                string("none"),
            ],
        )
        .unwrap();
        let text = Vector::Dictionary(DictionaryVector {
            values: std::sync::Arc::new(values.to_flat()),
            indices: AlignedBuffer::from_slice(&[0, 1, 0, 2, 0, 2, 0]),
            nulls: Some(Bitmap::from_bools(&[
                true, true, true, true, false, true, true,
            ])),
        });
        let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            true, true, false, true, true, false, true,
        ]));
        let pattern = Vector::new_constant(string(r"(\d+)"), text.len());
        for (func, arg, expected, unmatched) in [
            (ScalarFunc::RegexpExtract, ScalarValue::Int64(1), "17", ""),
            (ScalarFunc::RegexpExtract, ScalarValue::Int64(-1), "", ""),
            (ScalarFunc::RegexpReplace, string("<$1>"), "中<17>", "none"),
        ] {
            let arg = Vector::new_constant(arg, text.len());
            let got = eval_regex(
                func,
                &[&text, &pattern, &arg],
                Some(&mask),
                &DataType::Utf8,
                text.len(),
            )
            .unwrap();
            assert!(matches!(got, Vector::Dictionary(_)));
            assert_eq!(got.get_scalar(0), string(expected));
            assert_eq!(got.get_scalar(6), string(expected));
            assert_eq!(got.get_scalar(3), string(unmatched));
            assert!([1, 2, 4, 5].into_iter().all(|row| got.is_null(row)));
        }

        let invalid = Vector::new_constant(string("["), text.len());
        let null_only = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            false, true, false, false, true, false, false,
        ]));
        let args = [&text, &invalid];
        let eval = |sel| {
            eval_regex(
                ScalarFunc::RegexpExtract,
                &args,
                Some(sel),
                &DataType::Utf8,
                text.len(),
            )
        };
        let output = eval(&null_only).unwrap();
        assert!((0..output.len()).all(|i| output.is_null(i)));
        assert!(eval(&mask).is_err());
    }
}
