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

use goose_ir::PartitionTransform;

use super::ast::ColumnDef;
use super::ast::Ident;
use super::ast::Query;
use crate::SourceSpan;
use crate::lexer::Kind;
use crate::lexer::Token;

#[derive(Debug)]
pub struct SqlOption {
    pub key: String,
    pub member: Option<Ident>,
    pub value: OptionValue,
    pub span: SourceSpan,
}

impl SqlOption {
    pub fn key_text(&self) -> std::borrow::Cow<'_, str> {
        match &self.member {
            Some(id) => format!("{}.{}", self.key, id.value).into(),
            None => self.key.as_str().into(),
        }
    }
}

#[derive(Debug)]
pub enum OptionValue {
    Flag,
    Scalar(OptionAtom),
    List(Vec<OptionAtom>),
}

#[derive(Debug)]
pub enum OptionAtom {
    Identifier(Ident),
    String(String, StringSource),
    Number(String),
}

/// Byte positions in a decoded option can diverge from the submitted SQL at
/// doubled quotes and escape sequences. Store only the changes in that offset.
#[derive(Debug)]
pub struct StringSource {
    pub span: SourceSpan,
    shifts: Vec<(usize, usize)>,
}

impl StringSource {
    pub fn offset(&self, decoded: usize) -> usize {
        let n = self.shifts.partition_point(|&(pos, _)| pos <= decoded);
        self.span.start + decoded + self.shifts[..n].last().map_or(0, |&(_, shift)| shift)
    }
}

impl OptionAtom {
    pub(crate) fn string(token: Token<'_>) -> Self {
        let prefix = if token.kind == Kind::String { 1 } else { 2 };
        let span = SourceSpan {
            start: token.span.start + prefix,
            end: token.span.end - 1,
        };
        let mut shifts = Vec::new();
        let value = if token.kind == Kind::EscapedString {
            let mut text = String::new();
            let mut shift = 0;
            let mut record = |pos: usize, raw: usize| {
                if raw - pos != shift {
                    shift = raw - pos;
                    shifts.push((pos, shift));
                }
            };
            crate::lexer::escape_literal(token.text, |raw, ch| {
                record(text.len(), raw);
                text.push(ch);
            })
            .expect("validated escape literal");
            record(text.len(), span.end - span.start);
            text
        } else {
            let text = token.value();
            shifts.extend(
                text.match_indices('\'')
                    .enumerate()
                    .map(|(i, (pos, _))| (pos + 1, i + 1)),
            );
            text
        };
        Self::String(value, StringSource { span, shifts })
    }

    pub fn into_text(self) -> String {
        match self {
            Self::Identifier(id) => id.value,
            Self::String(value, _) | Self::Number(value) => value,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum ColumnSetting {
    Encoding,
    Compression,
}

#[derive(Debug)]
pub struct ColumnOverride {
    pub column: Ident,
    pub setting: ColumnSetting,
    pub value: String,
    pub span: SourceSpan,
}

#[derive(Debug)]
pub enum CopySource {
    Query(Box<Query>),
    Table(super::ast::ObjectName),
}

#[derive(Debug)]
pub struct ParsedCopy {
    pub source: CopySource,
    pub target_path: (String, SourceSpan),
    pub options: Vec<SqlOption>,
}

#[derive(Debug)]
pub struct ParsedCopyFrom {
    pub name: super::ast::ObjectName,
    pub location: (String, SourceSpan),
    pub options: Vec<SqlOption>,
}

#[derive(Debug)]
pub enum CreateSource {
    Columns(Vec<ColumnDef>),
    Query(Box<Query>, Option<Vec<ColumnDef>>),
}

#[derive(Debug)]
pub struct PartitionExpr {
    pub column: Ident,
    pub transform: PartitionTransform,
    pub span: Option<SourceSpan>,
}

impl From<Ident> for PartitionExpr {
    fn from(column: Ident) -> Self {
        Self {
            span: column.span,
            column,
            transform: PartitionTransform::Identity,
        }
    }
}

#[derive(Debug)]
pub struct ParsedCreate {
    pub temporary: bool,
    pub table_name: super::ast::ObjectName,
    pub source: CreateSource,
    pub partition_fields: Vec<PartitionExpr>,
    pub partition_span: Option<SourceSpan>,
    pub partition_columns: Vec<ColumnDef>,
    pub storage_span: Option<SourceSpan>,
    pub options: Vec<SqlOption>,
    pub iceberg: bool,
    pub column_overrides: Vec<ColumnOverride>,
    pub or_replace: bool,
    pub if_not_exists: bool,
}
